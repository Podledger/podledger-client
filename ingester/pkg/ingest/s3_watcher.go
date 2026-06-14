package ingest

import (
	"context"
	"fmt"
	"io"
	"log"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

type S3Watcher struct {
	client    *s3.Client
	bucket    string
	region    string
	watermark WatermarkStore

	// Cached prefixes for targeted scanning
	knownPrefixes []string
	scanCount     int
}

func NewS3Watcher(ctx context.Context, bucket, region string, wm WatermarkStore) (*S3Watcher, error) {
	cfg, err := config.LoadDefaultConfig(ctx, config.WithRegion(region))
	if err != nil {
		return nil, fmt.Errorf("unable to load SDK config: %w", err)
	}

	return &S3Watcher{
		client:    s3.NewFromConfig(cfg),
		bucket:    bucket,
		region:    region,
		watermark: wm,
	}, nil
}

// discoverPrefixes discovers tenant/cluster/category prefixes using delimiter-based listing.
// This is like doing "ls" at each directory level — very cheap, returns only prefix names.
// Returns prefixes like: ["tenant-1/cluster-1/metrics/", "tenant-1/cluster-1/costmetadata/", ...]
func (w *S3Watcher) discoverPrefixes(ctx context.Context) []string {
	var prefixes []string

	// Level 1: Discover tenant prefixes (root level "ls")
	tenantPaginator := s3.NewListObjectsV2Paginator(w.client, &s3.ListObjectsV2Input{
		Bucket:    aws.String(w.bucket),
		Delimiter: aws.String("/"),
	})

	var tenantPrefixes []string
	for tenantPaginator.HasMorePages() {
		page, err := tenantPaginator.NextPage(ctx)
		if err != nil {
			log.Printf("S3: Error discovering tenant prefixes: %v", err)
			return nil
		}
		for _, cp := range page.CommonPrefixes {
			tenantPrefixes = append(tenantPrefixes, *cp.Prefix)
		}
	}

	// Level 2: Discover cluster prefixes per tenant
	for _, tenantPrefix := range tenantPrefixes {
		clusterPaginator := s3.NewListObjectsV2Paginator(w.client, &s3.ListObjectsV2Input{
			Bucket:    aws.String(w.bucket),
			Delimiter: aws.String("/"),
			Prefix:    aws.String(tenantPrefix),
		})

		for clusterPaginator.HasMorePages() {
			page, err := clusterPaginator.NextPage(ctx)
			if err != nil {
				log.Printf("S3: Error discovering cluster prefixes for %s: %v", tenantPrefix, err)
				break
			}
			for _, cp := range page.CommonPrefixes {
				clusterPrefix := *cp.Prefix // e.g. "tenant-1/cluster-1/"
				for _, category := range KnownCategories {
					prefixes = append(prefixes, clusterPrefix+category+"/")
				}
			}
		}
	}

	log.Printf("S3: Discovered %d prefixes across %d tenants", len(prefixes), len(tenantPrefixes))
	return prefixes
}

func (w *S3Watcher) Start(ctx context.Context, eventCh chan<- FileEvent) error {
	log.Printf("Starting S3 Smart Watcher for bucket: %s", w.bucket)

	bucketID := fmt.Sprintf("s3://%s", w.bucket)

	// Load persisted watermark (survives restarts)
	watermarkTime, err := w.watermark.GetWatermark(ctx, bucketID)
	if err != nil {
		log.Printf("Warning: Failed to load watermark, starting from scratch: %v", err)
	}

	if watermarkTime.IsZero() {
		watermarkTime = time.Now().Add(-2 * time.Hour)
		log.Printf("S3: No watermark found. Starting from %v", watermarkTime)
	} else {
		log.Printf("S3: Resuming from watermark %v", watermarkTime)
	}

	pollInterval := MinPollInterval

	doScan := func() bool {
		// Refresh prefixes periodically or on first run
		if w.scanCount%PrefixRefreshCycles == 0 || len(w.knownPrefixes) == 0 {
			if discovered := w.discoverPrefixes(ctx); len(discovered) > 0 {
				w.knownPrefixes = discovered
			} else if len(w.knownPrefixes) == 0 {
				log.Printf("S3: No prefixes discovered, skipping scan")
				return false
			}
		}
		w.scanCount++

		foundNew := false
		maxModified := watermarkTime

		// Scan each prefix with StartAfter to minimize LIST response
		for _, prefix := range w.knownPrefixes {
			startAfter := ComputeStartAfterKey(prefix, watermarkTime)

			paginator := s3.NewListObjectsV2Paginator(w.client, &s3.ListObjectsV2Input{
				Bucket:     aws.String(w.bucket),
				Prefix:     aws.String(prefix),
				StartAfter: aws.String(startAfter),
			})

			for paginator.HasMorePages() {
				page, err := paginator.NextPage(ctx)
				if err != nil {
					log.Printf("S3: Error listing prefix %s: %v", prefix, err)
					break
				}

				for _, obj := range page.Contents {
					key := *obj.Key
					objModified := *obj.LastModified

					// Definitive filter: skip already-processed objects
					if !objModified.After(watermarkTime) {
						continue
					}

					tenantID, clusterName, category, epoch, fileType, ok := ParseObjectKey(key)
					if !ok {
						continue
					}

					eventCh <- FileEvent{
						TenantID:    tenantID,
						ClusterName: clusterName,
						Epoch:       epoch,
						FileType:    fileType,
						Path:        key,
						Category:    category,
						Provider:    "aws",
						Bucket:      w.bucket,
					}

					foundNew = true
					if objModified.After(maxModified) {
						maxModified = objModified
					}
				}
			}
		}

		// Persist watermark AFTER all prefixes are scanned
		if foundNew {
			watermarkTime = maxModified
			if err := w.watermark.SetWatermark(ctx, bucketID, watermarkTime); err != nil {
				log.Printf("Warning: Failed to persist S3 watermark: %v", err)
			}
		}

		return foundNew
	}

	// Initial Scan
	foundNew := doScan()
	pollInterval = AdaptiveInterval(pollInterval, foundNew)

	for {
		select {
		case <-time.After(pollInterval):
			foundNew = doScan()
			pollInterval = AdaptiveInterval(pollInterval, foundNew)
			log.Printf("S3: Next poll in %v", pollInterval)
		case <-ctx.Done():
			return nil
		}
	}
}

func (w *S3Watcher) Download(ctx context.Context, path string) (io.ReadCloser, error) {
	out, err := w.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(w.bucket),
		Key:    aws.String(path),
	})
	if err != nil {
		return nil, err
	}
	return out.Body, nil
}

func (w *S3Watcher) Ping(ctx context.Context) error {
	_, err := w.client.HeadBucket(ctx, &s3.HeadBucketInput{
		Bucket: aws.String(w.bucket),
	})
	if err != nil {
		return fmt.Errorf("s3 connect failed (bucket: %s): %w", w.bucket, err)
	}
	return nil
}
