package ingest

import (
	"context"
	"fmt"
	"io"
	"log"
	"time"

	"cloud.google.com/go/storage"
	"google.golang.org/api/iterator"
)

type GCPWatcher struct {
	client    *storage.Client
	bucket    string
	watermark WatermarkStore

	// Cached prefixes for targeted scanning
	knownPrefixes []string
	scanCount     int
}

func NewGCPWatcher(ctx context.Context, bucket string, wm WatermarkStore) (*GCPWatcher, error) {
	client, err := storage.NewClient(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to create gcp client: %w", err)
	}

	return &GCPWatcher{
		client:    client,
		bucket:    bucket,
		watermark: wm,
	}, nil
}

// discoverPrefixes discovers tenant/cluster/category prefixes using delimiter-based listing.
// GCS Objects() with Delimiter returns prefix-only results (virtual directories).
// Returns prefixes like: ["tenant-1/cluster-1/metrics/", "tenant-1/cluster-1/costmetadata/", ...]
func (w *GCPWatcher) discoverPrefixes(ctx context.Context) []string {
	var prefixes []string

	// Level 1: Discover tenant prefixes
	tenantIt := w.client.Bucket(w.bucket).Objects(ctx, &storage.Query{
		Delimiter: "/",
	})

	var tenantPrefixes []string
	for {
		attrs, err := tenantIt.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			log.Printf("GCP: Error discovering tenant prefixes: %v", err)
			return nil
		}
		// Prefix-only results have Prefix set and Name empty
		if attrs.Prefix != "" {
			tenantPrefixes = append(tenantPrefixes, attrs.Prefix)
		}
	}

	// Level 2: Discover cluster prefixes per tenant
	for _, tenantPrefix := range tenantPrefixes {
		clusterIt := w.client.Bucket(w.bucket).Objects(ctx, &storage.Query{
			Delimiter: "/",
			Prefix:    tenantPrefix,
		})

		for {
			attrs, err := clusterIt.Next()
			if err == iterator.Done {
				break
			}
			if err != nil {
				log.Printf("GCP: Error discovering cluster prefixes for %s: %v", tenantPrefix, err)
				break
			}
			if attrs.Prefix != "" {
				clusterPrefix := attrs.Prefix // e.g. "tenant-1/cluster-1/"
				for _, category := range KnownCategories {
					prefixes = append(prefixes, clusterPrefix+category+"/")
				}
			}
		}
	}

	log.Printf("GCP: Discovered %d prefixes across %d tenants", len(prefixes), len(tenantPrefixes))
	return prefixes
}

func (w *GCPWatcher) Start(ctx context.Context, eventCh chan<- FileEvent) error {
	log.Printf("Starting GCP Smart Watcher for bucket: %s", w.bucket)

	bucketID := fmt.Sprintf("gcs://%s", w.bucket)

	// Load persisted watermark (survives restarts)
	watermarkTime, err := w.watermark.GetWatermark(ctx, bucketID)
	if err != nil {
		log.Printf("Warning: Failed to load watermark, starting from scratch: %v", err)
	}

	if watermarkTime.IsZero() {
		watermarkTime = time.Now().Add(-2 * time.Hour)
		log.Printf("GCP: No watermark found. Starting from %v", watermarkTime)
	} else {
		log.Printf("GCP: Resuming from watermark %v", watermarkTime)
	}

	pollInterval := MinPollInterval

	doScan := func() bool {
		// Refresh prefixes periodically or on first run
		if w.scanCount%PrefixRefreshCycles == 0 || len(w.knownPrefixes) == 0 {
			if discovered := w.discoverPrefixes(ctx); len(discovered) > 0 {
				w.knownPrefixes = discovered
			} else if len(w.knownPrefixes) == 0 {
				log.Printf("GCP: No prefixes discovered, skipping scan")
				return false
			}
		}
		w.scanCount++

		foundNew := false
		maxModified := watermarkTime

		// Scan each prefix with StartOffset to skip past old epochs
		for _, prefix := range w.knownPrefixes {
			startOffset := ComputeStartAfterKey(prefix, watermarkTime)

			it := w.client.Bucket(w.bucket).Objects(ctx, &storage.Query{
				Prefix:      prefix,
				StartOffset: startOffset,
			})

			for {
				attrs, err := it.Next()
				if err == iterator.Done {
					break
				}
				if err != nil {
					log.Printf("GCP: Error listing prefix %s: %v", prefix, err)
					break
				}

				key := attrs.Name
				objModified := attrs.Updated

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
					Provider:    "gcp",
					Bucket:      w.bucket,
				}

				foundNew = true
				if objModified.After(maxModified) {
					maxModified = objModified
				}
			}
		}

		// Persist watermark AFTER all prefixes are scanned
		if foundNew {
			watermarkTime = maxModified
			if err := w.watermark.SetWatermark(ctx, bucketID, watermarkTime); err != nil {
				log.Printf("Warning: Failed to persist GCP watermark: %v", err)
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
			log.Printf("GCP: Next poll in %v", pollInterval)
		case <-ctx.Done():
			return nil
		}
	}
}

func (w *GCPWatcher) Download(ctx context.Context, path string) (io.ReadCloser, error) {
	rc, err := w.client.Bucket(w.bucket).Object(path).NewReader(ctx)
	if err != nil {
		return nil, err
	}
	return rc, nil
}

func (w *GCPWatcher) Ping(ctx context.Context) error {
	_, err := w.client.Bucket(w.bucket).Attrs(ctx)
	if err != nil {
		return fmt.Errorf("gcp connect failed (bucket: %s): %w", w.bucket, err)
	}
	return nil
}
