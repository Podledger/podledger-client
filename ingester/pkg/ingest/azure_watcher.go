package ingest

import (
	"context"
	"fmt"
	"io"
	"log"
	"strings"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
)

type AzureWatcher struct {
	client      *azblob.Client
	container   string
	accountName string
	watermark   WatermarkStore

	// Cached prefixes for targeted scanning
	knownPrefixes []string
	scanCount     int
}

// NewAzureWatcher creates a watcher for Azure Blob Storage using Workload Identity
func NewAzureWatcher(accountName, container string, wm WatermarkStore) (*AzureWatcher, error) {
	if accountName == "" || container == "" {
		return nil, fmt.Errorf("accountName and container must be provided")
	}

	// Use DefaultAzureCredential (supports Workload Identity, Managed Identity, CLI)
	cred, err := azidentity.NewDefaultAzureCredential(nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create default azure credential: %w", err)
	}

	serviceURL := fmt.Sprintf("https://%s.blob.core.windows.net/", accountName)
	client, err := azblob.NewClient(serviceURL, cred, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create azure client with credential: %w", err)
	}

	return &AzureWatcher{
		client:      client,
		container:   container,
		accountName: accountName,
		watermark:   wm,
	}, nil
}

// discoverPrefixes discovers tenant/cluster/category prefixes by doing a shallow flat listing.
// It lists with MaxResults per level to discover unique namespace prefixes efficiently.
// Returns prefixes like: ["tenant-1/cluster-1/metrics/", "tenant-1/cluster-1/costmetadata/", ...]
func (w *AzureWatcher) discoverPrefixes(ctx context.Context) []string {
	// Azure's flat client doesn't have a hierarchy pager, so we discover
	// prefixes by listing a small sample and extracting unique paths.
	maxResults := int32(5000) // enough to discover all tenant/cluster combos
	pager := w.client.NewListBlobsFlatPager(w.container, &azblob.ListBlobsFlatOptions{
		MaxResults: &maxResults,
	})

	prefixSet := make(map[string]bool)
	for pager.More() {
		resp, err := pager.NextPage(ctx)
		if err != nil {
			log.Printf("Azure: Error discovering prefixes: %v", err)
			return nil
		}

		for _, blob := range resp.Segment.BlobItems {
			key := *blob.Name
			// Extract TENANT/CLUSTER/CATEGORY/ from TENANT/CLUSTER/CATEGORY/EPOCH/FILENAME
			parts := strings.Split(key, "/")
			if len(parts) < 5 {
				continue
			}
			category := parts[2]
			if category != "metrics" && category != "costmetadata" {
				continue
			}
			prefix := parts[0] + "/" + parts[1] + "/" + category + "/"
			prefixSet[prefix] = true
		}

		// Once we've seen enough blobs to discover all prefixes, stop.
		// The first page is usually sufficient for prefix discovery.
		break
	}

	var prefixes []string
	for p := range prefixSet {
		prefixes = append(prefixes, p)
	}

	log.Printf("Azure: Discovered %d prefixes", len(prefixes))
	return prefixes
}

func (w *AzureWatcher) Start(ctx context.Context, eventCh chan<- FileEvent) error {
	log.Printf("Starting Azure Smart Watcher for container: %s", w.container)

	bucketID := fmt.Sprintf("azure://%s/%s", w.accountName, w.container)

	// Load persisted watermark (survives restarts)
	watermarkTime, err := w.watermark.GetWatermark(ctx, bucketID)
	if err != nil {
		log.Printf("Warning: Failed to load watermark, starting from scratch: %v", err)
	}

	if watermarkTime.IsZero() {
		watermarkTime = time.Now().Add(-2 * time.Hour)
		log.Printf("Azure: No watermark found. Starting from %v", watermarkTime)
	} else {
		log.Printf("Azure: Resuming from watermark %v", watermarkTime)
	}

	pollInterval := MinPollInterval

	doScan := func() bool {
		// Refresh prefixes periodically or on first run
		if w.scanCount%PrefixRefreshCycles == 0 || len(w.knownPrefixes) == 0 {
			if discovered := w.discoverPrefixes(ctx); len(discovered) > 0 {
				w.knownPrefixes = discovered
			} else if len(w.knownPrefixes) == 0 {
				log.Printf("Azure: No prefixes discovered, skipping scan")
				return false
			}
		}
		w.scanCount++

		foundNew := false
		maxModified := watermarkTime

		// Scan each prefix — prefix scoping reduces LIST response significantly
		for _, prefix := range w.knownPrefixes {
			pager := w.client.NewListBlobsFlatPager(w.container, &azblob.ListBlobsFlatOptions{
				Prefix: &prefix,
			})

			for pager.More() {
				resp, err := pager.NextPage(ctx)
				if err != nil {
					log.Printf("Azure: Error listing prefix %s: %v", prefix, err)
					break
				}

				for _, blob := range resp.Segment.BlobItems {
					key := *blob.Name
					objModified := *blob.Properties.LastModified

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
						Provider:    "azure",
						Bucket:      w.container,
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
				log.Printf("Warning: Failed to persist Azure watermark: %v", err)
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
			log.Printf("Azure: Next poll in %v", pollInterval)
		case <-ctx.Done():
			return nil
		}
	}
}

func (w *AzureWatcher) Download(ctx context.Context, path string) (io.ReadCloser, error) {
	resp, err := w.client.DownloadStream(ctx, w.container, path, nil)
	if err != nil {
		return nil, err
	}
	return resp.Body, nil
}

func (w *AzureWatcher) Ping(ctx context.Context) error {
	pager := w.client.NewListBlobsFlatPager(w.container, &azblob.ListBlobsFlatOptions{
		MaxResults: &[]int32{1}[0],
	})

	if pager.More() {
		_, err := pager.NextPage(ctx)
		if err != nil {
			return fmt.Errorf("azure connect failed (container: %s): %w", w.container, err)
		}
	}
	return nil
}
