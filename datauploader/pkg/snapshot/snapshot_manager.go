package snapshot

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/podledger/podledger/pkg/metrics"
	"github.com/podledger/podledger/pkg/models"
	"github.com/podledger/podledger/pkg/storage"
	"github.com/podledger/podledger/pkg/uploader"
)

// FailedUpload represents a failed upload attempt
type FailedUpload struct {
	Epoch      int64
	FilePath   string
	RetryCount int
	LastError  string
}

// SnapshotManager manages periodic snapshots and uploads
type SnapshotManager struct {
	storage         *storage.LocalStorage
	uploader        uploader.Uploader
	metricsProvider metrics.Provider
	tenantID        string
	clusterName     string
	interval        time.Duration
	failedDir       string
	failedUploads   map[string]*FailedUpload
	state           *UploadState // State tracker
	statePath       string       // Path to state file
	mu              sync.Mutex
	stopCh          chan struct{}
}

// NewSnapshotManager creates a new snapshot manager
func NewSnapshotManager(
	storage *storage.LocalStorage,
	uploader uploader.Uploader,
	metricsProvider metrics.Provider,
	tenantID string,
	clusterName string,
	interval time.Duration,
	dataDir string,
) *SnapshotManager {
	failedDir := filepath.Join(dataDir, "failed")
	os.MkdirAll(failedDir, 0755)

	return &SnapshotManager{
		storage:         storage,
		uploader:        uploader,
		metricsProvider: metricsProvider,
		tenantID:        tenantID,
		clusterName:     clusterName,
		interval:        interval,
		failedDir:       failedDir,
		failedUploads:   make(map[string]*FailedUpload),
		state:           NewUploadState(),
		statePath:       filepath.Join(dataDir, "upload_state.json"),
		stopCh:          make(chan struct{}),
	}
}

// Start begins the snapshot loop
func (sm *SnapshotManager) Start(ctx context.Context) {
	ticker := time.NewTicker(sm.interval)
	defer ticker.Stop()

	log.Printf("Starting snapshot manager with interval: %v", sm.interval)

	// Load any previously failed uploads
	sm.loadFailedUploads()

	// Load previous upload state
	if err := sm.state.Load(sm.statePath); err != nil {
		log.Printf("Warning: failed to load upload state: %v", err)
	}

	// Retry failed uploads on startup
	go sm.retryFailedUploads(ctx)

	for {
		select {
		case <-ticker.C:
			if err := sm.takeSnapshot(ctx); err != nil {
				log.Printf("Error taking snapshot: %v", err)
			}
		case <-sm.stopCh:
			log.Println("Stopping snapshot manager")
			return
		case <-ctx.Done():
			log.Println("Context cancelled, stopping snapshot manager")
			return
		}
	}
}

// Stop stops the snapshot manager
func (sm *SnapshotManager) Stop() {
	close(sm.stopCh)
}

// takeSnapshot creates and uploads a snapshot
func (sm *SnapshotManager) takeSnapshot(ctx context.Context) error {
	// Calculate epoch (start of 5-minute window in UTC)
	now := time.Now().UTC()
	epoch := now.Truncate(sm.interval).Unix()

	log.Printf("Taking snapshot for epoch: %d (%s)", epoch, time.Unix(epoch, 0).Format(time.RFC3339))

	// Aggregate and upload metadata (only changed, skip empty)
	resourceTypes := map[string]string{
		storage.NodesDir: "nodes.json",
		storage.PodsDir:  "pods.json",
		storage.PVsDir:   "pvs.json",
		storage.PVCsDir:  "pvcs.json",
		storage.LBsDir:   "lbs.json",
	}

	uploadErrors := 0
	for dir, filename := range resourceTypes {
		relPath := fmt.Sprintf("costmetadata/%d/%s", epoch, filename)
		if err := sm.aggregateAndUpload(ctx, epoch, dir, relPath); err != nil {
			log.Printf("Failed to upload metadata %s: %v", filename, err)
			sm.recordFailedUpload(epoch, relPath, err)
			uploadErrors++
		} else {
			// Update state on success
			sm.state.UpdateLastUpload(dir, now)
		}
	}

	// Collect and upload metrics (ALWAYS — these serve as the natural heartbeat)
	if err := sm.collectAndUploadMetrics(ctx, epoch); err != nil {
		log.Printf("Failed to upload metrics: %v", err)
		uploadErrors++
	}

	// Upload heartbeat (always, overwrites same file — lightweight health signal)
	if err := sm.uploadHeartbeat(ctx, epoch, uploadErrors); err != nil {
		log.Printf("Warning: Failed to upload heartbeat: %v", err)
	}

	// Persist state
	if err := sm.state.Save(sm.statePath); err != nil {
		log.Printf("Failed to save upload state: %v", err)
	}

	// Clean up deleted resources ONLY if there were no upload errors
	if uploadErrors == 0 {
		sm.storage.CleanupDeleted()
	} else {
		log.Printf("Skipping cleanup due to %d upload errors", uploadErrors)
	}

	return nil
}

// collectAndUploadMetrics fetches current metrics and uploads them
func (sm *SnapshotManager) collectAndUploadMetrics(ctx context.Context, epoch int64) error {
	pods := sm.storage.GetPods()
	podMetrics, err := sm.metricsProvider.GetPodMetrics(ctx, pods)
	if err != nil {
		return fmt.Errorf("failed to get pod metrics: %w", err)
	}

	// Convert map to slice
	var pmSlice []models.PodMetrics
	for _, pm := range podMetrics {
		pmSlice = append(pmSlice, pm)
	}

	data, err := json.MarshalIndent(pmSlice, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal metrics: %w", err)
	}

	// Upload to metrics/$epoch/pods.json
	// Path: $tenantID/$clusterName/metrics/$epoch/pods.json
	podsRelPath := fmt.Sprintf("metrics/%d/pods.json", epoch)

	if err := sm.uploadData(ctx, epoch, podsRelPath, data); err != nil {
		return fmt.Errorf("failed to upload metrics pods: %w", err)
	}

	log.Printf("Successfully uploaded metrics for epoch %d (%d pods)", epoch, len(pmSlice))

	// Node Metrics
	nodes := sm.storage.GetNodes()
	nodeMetrics, err := sm.metricsProvider.GetNodeMetrics(ctx, nodes)
	if err != nil {
		// Log error but continue (fail soft if partial failure)
		log.Printf("Warning: failed to get node metrics: %v", err)
	} else {
		var nmSlice []models.NodeMetrics
		for _, nm := range nodeMetrics {
			nmSlice = append(nmSlice, nm)
		}

		nodeData, err := json.MarshalIndent(nmSlice, "", "  ")
		if err != nil {
			return fmt.Errorf("failed to marshal node metrics: %w", err)
		}

		nodeRelPath := fmt.Sprintf("metrics/%d/nodes.json", epoch)
		if err := sm.uploadData(ctx, epoch, nodeRelPath, nodeData); err != nil {
			return fmt.Errorf("failed to upload node metrics: %w", err)
		}
		log.Printf("Successfully uploaded node metrics for epoch %d (%d nodes)", epoch, len(nmSlice))
	}

	return nil
}

// aggregateAndUpload reads changed files from a directory, aggregates them into an array, and uploads.
// If nothing changed since the last upload, it skips the upload entirely (heartbeat.json handles liveness).
func (sm *SnapshotManager) aggregateAndUpload(ctx context.Context, epoch int64, dir, relPath string) error {
	dataDir := filepath.Dir(sm.failedDir) // Get parent of failed dir
	dirPath := filepath.Join(dataDir, dir)
	lastUpload := sm.state.GetLastUpload(dir)

	// Read all JSON files from directory
	entries, err := os.ReadDir(dirPath)
	if err != nil {
		if os.IsNotExist(err) {
			// Directory doesn't exist yet, nothing to upload
			log.Printf("No data directory for %s yet, skipping", dir)
			return nil
		}
		return fmt.Errorf("failed to read directory: %w", err)
	}

	// Collect JSON objects that have changed since last upload
	var jsonObjects []json.RawMessage
	changedCount := 0

	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".json" {
			continue
		}

		info, err := entry.Info()
		if err != nil {
			continue
		}

		// Differential Sync Logic:
		// Only include if ModifiedTime > LastUploadTime
		if !info.ModTime().After(lastUpload) {
			continue
		}

		filePath := filepath.Join(dirPath, entry.Name())
		data, err := os.ReadFile(filePath)
		if err != nil {
			log.Printf("Warning: failed to read %s: %v", filePath, err)
			continue
		}

		jsonObjects = append(jsonObjects, json.RawMessage(data))
		changedCount++
	}

	// Skip upload if nothing changed — heartbeat.json handles liveness signaling
	if len(jsonObjects) == 0 {
		log.Printf("No changes in %s since %s, skipping upload", dir, lastUpload.Format(time.RFC3339))
		return nil
	}

	log.Printf("Found %d changed items in %s (since %s)", changedCount, dir, lastUpload.Format(time.RFC3339))

	// Marshal into array
	arrayData, err := json.MarshalIndent(jsonObjects, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal array: %w", err)
	}

	return sm.uploadData(ctx, epoch, relPath, arrayData)
}

// uploadData uploads data to cloud storage
func (sm *SnapshotManager) uploadData(ctx context.Context, epoch int64, relPath string, data []byte) error {
	// Construct cloud storage path: $tenant_id/$cluster_name/$relPath
	cloudPath := fmt.Sprintf("%s/%s/%s", sm.tenantID, sm.clusterName, relPath)

	// Upload to cloud storage
	reader := bytes.NewReader(data)
	if err := sm.uploader.Upload(ctx, cloudPath, reader); err != nil {
		return fmt.Errorf("failed to upload: %w", err)
	}

	// Remove from failed uploads if it was there
	sm.mu.Lock()
	delete(sm.failedUploads, fmt.Sprintf("%d-%s", epoch, relPath))
	sm.mu.Unlock()

	return nil
}

// uploadHeartbeat writes a heartbeat.json file at a fixed path (overwritten each cycle).
// This serves as a lightweight health signal for monitoring.
func (sm *SnapshotManager) uploadHeartbeat(ctx context.Context, epoch int64, uploadErrors int) error {
	status := "ok"
	if uploadErrors > 0 {
		status = "degraded"
	}

	heartbeat := map[string]interface{}{
		"cluster_name":  sm.clusterName,
		"tenant_id":     sm.tenantID,
		"timestamp":     time.Now().UTC().Format(time.RFC3339),
		"epoch":         epoch,
		"status":        status,
		"upload_errors": uploadErrors,
		"resources": map[string]int{
			"nodes": len(sm.storage.GetNodes()),
			"pods":  len(sm.storage.GetPods()),
			"pvs":   len(sm.storage.GetPVs()),
			"pvcs":  len(sm.storage.GetPVCs()),
			"lbs":   len(sm.storage.GetLBs()),
		},
		"version": "1.0",
	}

	data, err := json.MarshalIndent(heartbeat, "", "  ")
	if err != nil {
		return err
	}

	// Fixed path — overwrites each cycle (not per-epoch)
	cloudPath := fmt.Sprintf("%s/%s/heartbeat.json", sm.tenantID, sm.clusterName)
	reader := bytes.NewReader(data)
	return sm.uploader.Upload(ctx, cloudPath, reader)
}

// recordFailedUpload records a failed upload for retry
func (sm *SnapshotManager) recordFailedUpload(epoch int64, filename string, err error) {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	key := fmt.Sprintf("%d-%s", epoch, filename)

	if existing, ok := sm.failedUploads[key]; ok {
		existing.RetryCount++
		existing.LastError = err.Error()
	} else {
		sm.failedUploads[key] = &FailedUpload{
			Epoch:      epoch,
			FilePath:   filename,
			RetryCount: 1,
			LastError:  err.Error(),
		}
	}

	// Save failed uploads to disk
	sm.saveFailedUploads()
}

// retryFailedUploads periodically retries failed uploads
func (sm *SnapshotManager) retryFailedUploads(ctx context.Context) {
	ticker := time.NewTicker(1 * time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			sm.mu.Lock()
			uploads := make([]*FailedUpload, 0, len(sm.failedUploads))
			for _, upload := range sm.failedUploads {
				uploads = append(uploads, upload)
			}
			sm.mu.Unlock()

			for _, upload := range uploads {
				// Skip if retried too many times (max 10 retries)
				if upload.RetryCount > 10 {
					log.Printf("Skipping upload %s after %d retries", upload.FilePath, upload.RetryCount)
					continue
				}

				log.Printf("Retrying upload: %s (epoch: %d, attempt: %d)", upload.FilePath, upload.Epoch, upload.RetryCount+1)

				// Heuristic to determine source directory from filepath (which now contains costmetadata/EPOCH/filename)
				baseName := filepath.Base(upload.FilePath)
				dirMap := map[string]string{
					"nodes.json": storage.NodesDir,
					"pods.json":  storage.PodsDir,
					"pvs.json":   storage.PVsDir,
					"pvcs.json":  storage.PVCsDir,
					"lbs.json":   storage.LBsDir,
				}

				dir := dirMap[baseName]
				// If not in map, it might be metrics or something else we can't easily retry aggregate logic for without more context.
				// For metrics, we already use uploadData directly which doesn't use aggregate logic.
				// So this loop primarily handles METADATA aggregation retries.

				if dir != "" {
					if err := sm.aggregateAndUpload(ctx, upload.Epoch, dir, upload.FilePath); err != nil {
						log.Printf("Retry failed: %v", err)
						sm.recordFailedUpload(upload.Epoch, upload.FilePath, err)
					} else {
						log.Printf("Retry successful: %s", upload.FilePath)
					}
				} else {
					// Handling metrics retry which are pure data uploads?
					// Current architecture makes retrying metrics hard because we don't persist the raw data on disk in the same way.
					// We generate metrics on the fly. We can't retry generation for old epochs easily.
					// So effectively we skip non-metadata retries here unless we change how we store metrics.
					// Given previous code just logged, let's log and remove.
					log.Printf("Skipping retry for non-metadata file (metrics not persistent): %s", upload.FilePath)
					sm.mu.Lock()
					delete(sm.failedUploads, fmt.Sprintf("%d-%s", upload.Epoch, upload.FilePath))
					sm.mu.Unlock()
				}
			}
		case <-sm.stopCh:
			return
		case <-ctx.Done():
			return
		}
	}
}

// saveFailedUploads saves failed uploads to disk
func (sm *SnapshotManager) saveFailedUploads() {
	filePath := filepath.Join(sm.failedDir, "failed_uploads.json")

	data, err := json.MarshalIndent(sm.failedUploads, "", "  ")
	if err != nil {
		log.Printf("Failed to marshal failed uploads: %v", err)
		return
	}

	if err := os.WriteFile(filePath, data, 0644); err != nil {
		log.Printf("Failed to write failed uploads: %v", err)
	}
}

// loadFailedUploads loads failed uploads from disk
func (sm *SnapshotManager) loadFailedUploads() {
	filePath := filepath.Join(sm.failedDir, "failed_uploads.json")

	data, err := os.ReadFile(filePath)
	if err != nil {
		if !os.IsNotExist(err) {
			log.Printf("Failed to read failed uploads: %v", err)
		}
		return
	}

	if err := json.Unmarshal(data, &sm.failedUploads); err != nil {
		log.Printf("Failed to unmarshal failed uploads: %v", err)
	} else {
		log.Printf("Loaded %d failed uploads from disk", len(sm.failedUploads))
	}
}
