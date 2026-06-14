package ingest

import (
	"context"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"
)

// FileEvent represents a file discovered in cloud storage
type FileEvent struct {
	TenantID    string
	ClusterName string
	Epoch       int64
	FileType    string // "nodes", "pods", "pvs", etc.
	Path        string
	Category    string // "metrics" or "costmetadata"
	Provider    string
	Bucket      string
}

// Watcher interface for cloud storage providers
type Watcher interface {
	// Start polling for new files. Sends events to the channel.
	Start(ctx context.Context, eventCh chan<- FileEvent) error

	// Download retrieves the file content
	Download(ctx context.Context, path string) (io.ReadCloser, error)
}

// WatermarkStore abstracts persistence of the last-processed object timestamp.
// Each watcher uses this to resume from where it left off.
type WatermarkStore interface {
	GetWatermark(ctx context.Context, bucketID string) (time.Time, error)
	SetWatermark(ctx context.Context, bucketID string, lastModified time.Time) error
}

const (
	// Adaptive polling bounds
	MinPollInterval = 15 * time.Second
	MaxPollInterval = 5 * time.Minute

	// StartAfterBuffer is subtracted from the watermark time when computing the
	// StartAfter key for LIST operations. Catches late/delayed uploads.
	StartAfterBuffer = 2 * time.Hour

	// PrefixRefreshCycles controls how often prefix discovery re-runs.
	// Every Nth scan cycle, we re-discover tenant/cluster prefixes to find new ones.
	PrefixRefreshCycles = 10
)

// KnownCategories are the data categories the ingester looks for in cloud storage.
var KnownCategories = []string{"metrics", "costmetadata"}

// AdaptiveInterval calculates the next poll interval using exponential backoff.
// If new files were found, reset to MinPollInterval. Otherwise double (up to Max).
func AdaptiveInterval(current time.Duration, foundNew bool) time.Duration {
	if foundNew {
		return MinPollInterval
	}
	next := current * 2
	if next > MaxPollInterval {
		return MaxPollInterval
	}
	return next
}

// ParseObjectKey parses a cloud storage key into its components.
// Expected format: TENANT/CLUSTER/CATEGORY/EPOCH/FILENAME
// Returns (tenantID, clusterName, category, epoch, fileType, ok)
func ParseObjectKey(key string) (tenantID, clusterName, category string, epoch int64, fileType string, ok bool) {
	parts := strings.Split(key, "/")
	if len(parts) < 5 {
		return "", "", "", 0, "", false
	}

	tenantID = parts[0]
	clusterName = parts[1]
	category = parts[2]

	if category != "metrics" && category != "costmetadata" {
		return "", "", "", 0, "", false
	}

	epoch, err := strconv.ParseInt(parts[3], 10, 64)
	if err != nil {
		return "", "", "", 0, "", false
	}

	fileType = strings.TrimSuffix(parts[4], ".json")
	return tenantID, clusterName, category, epoch, fileType, true
}

// ComputeStartAfterKey computes the StartAfter key for a given prefix and watermark.
// It subtracts StartAfterBuffer from the watermark to catch late uploads, converts
// to a Unix epoch, and appends it to the prefix for lexicographic skipping.
func ComputeStartAfterKey(prefix string, watermarkTime time.Time) string {
	startEpoch := watermarkTime.Add(-StartAfterBuffer).Unix()
	return fmt.Sprintf("%s%d", prefix, startEpoch)
}
