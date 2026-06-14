package ingest

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"sync"
	"time"

	"github.com/podledger/podledger-ingester/pkg/models"
	"github.com/podledger/podledger-ingester/pkg/pricing"
	"github.com/podledger/podledger-ingester/pkg/storage"
)

// Downloader abstracts the file fetcher (S3, GCS, Local)
type Downloader interface {
	Download(ctx context.Context, path string) (io.ReadCloser, error)
	Ping(ctx context.Context) error
}

// Processor handles the ingestion pipeline
type Processor struct {
	DB              *storage.DB
	Downloader      Downloader
	PricingWorker   *pricing.Worker
	resolvedRegions sync.Map // cache for clusters with known regions
}

// NewProcessor creates a new processor
func NewProcessor(db *storage.DB, dl Downloader, pw *pricing.Worker) *Processor {
	return &Processor{
		DB:            db,
		Downloader:    dl,
		PricingWorker: pw,
	}
}

// Start consumes events from the channel
func (p *Processor) Start(ctx context.Context, eventCh <-chan FileEvent) {
	log.Println("Processor started waiting for events...")
	for {
		select {
		case evt, ok := <-eventCh:
			if !ok {
				return
			}
			if err := p.Process(ctx, evt); err != nil {
				log.Printf("Failed to process event %s: %v", evt.Path, err)
			}
		case <-ctx.Done():
			return
		}
	}
}

// Process routes the file event to the correct handler
func (p *Processor) Process(ctx context.Context, evt FileEvent) error {
	log.Printf("Processing %s (%s)", evt.Path, evt.FileType)

	rc, err := p.Downloader.Download(ctx, evt.Path)
	if err != nil {
		return fmt.Errorf("download failed: %w", err)
	}
	defer rc.Close()

	// Timestamp from Epoch
	ts := time.Unix(evt.Epoch, 0)

	// Create/Get Cluster ID?
	// For V1, we need to lookup Cluster ID by (Tenant, Name).
	// For now, I will assume we have a helper or just "GetOrCreate".
	// Let's implement GetOrCreateCluster in this method using the DB.

	// TODO: Cache this lookup
	clusterID, err := p.getOrCreateCluster(ctx, evt.TenantID, evt.ClusterName, evt.Provider, "region-todo", ts)
	if err != nil {
		return fmt.Errorf("cluster/tenant resolve failed: %w", err)
	}

	switch evt.FileType {
	case "nodes":
		return p.processNodes(ctx, rc, clusterID, ts, evt.Category)
	case "pods":
		return p.processPods(ctx, rc, clusterID, ts, evt.Category)
	case "pvcs":
		return p.processPVCs(ctx, rc, clusterID, ts)
	case "pvs":
		return p.processPVs(ctx, rc, clusterID, ts, evt.Category, evt.Provider)
	case "lbs", "loadbalancers", "services": // Handle all potential file names
		return p.processLBs(ctx, rc, clusterID, ts, evt.Category, evt.Provider)
	default:
		log.Printf("Unknown file type: %s", evt.FileType)
	}

	return nil
}

func (p *Processor) getOrCreateCluster(ctx context.Context, tenantName, clusterName, provider, region string, lastSeen time.Time) (string, error) {
	// Simple lookup logic (Ideally moved to storage package)
	// We need to resolve Tenant ID first.
	// This requires SQL queries. I can't do it comfortably here without storage methods.
	// I'll assume we have a method in DB: db.RegisterCluster(...)
	return p.DB.RegisterCluster(ctx, tenantName, clusterName, provider, region, lastSeen)
}

func (p *Processor) processNodes(ctx context.Context, r io.Reader, clusterID string, ts time.Time, category string) error {
	// 1. Metadata Stream
	if category == "costmetadata" {
		var nodes []models.Node
		if err := json.NewDecoder(r).Decode(&nodes); err != nil {
			return fmt.Errorf("json decode failed: %w", err)
		}

		// Update Cluster Region if possible (infer from nodes)
		if len(nodes) > 0 && nodes[0].Region != "" {
			// Check cache to avoid repeated DB calls
			if _, ok := p.resolvedRegions.Load(clusterID); !ok {
				// Best effort update
				if err := p.DB.UpdateClusterRegion(ctx, clusterID, nodes[0].Region); err != nil {
					log.Printf("Warning: Failed to update inferred cluster region: %v", err)
				} else {
					// Mark as resolved
					p.resolvedRegions.Store(clusterID, true)
					// Trigger Pricing Refresh (New Region possibly)
					if p.PricingWorker != nil {
						p.PricingWorker.TriggerSync()
					}
				}
			}
		}

		return p.DB.UpsertNodesRegistry(ctx, clusterID, nodes)
	}

	// 2. Metrics Stream - USAGE ONLY
	var metrics []models.NodeMetrics
	if err := json.NewDecoder(r).Decode(&metrics); err != nil {
		return fmt.Errorf("json decode failed: %w", err)
	}

	if len(metrics) == 0 {
		return nil
	}

	// Ingest High-Frequency Usage Data
	var rows []storage.NodeUsageRow
	for _, m := range metrics {
		row := storage.NodeUsageRow{
			Timestamp:   ts,
			ClusterID:   clusterID,
			UID:         m.UID,
			UsageCPUAvg: m.CPUUsageAvg / 1000.0, // millicores → cores
			UsageCPUMax: m.CPUUsageMax / 1000.0,
			UsageRAMAvg: float64(m.MemUsageAvg) / (1024 * 1024 * 1024), // Bytes → GB
			UsageRAMMax: float64(m.MemUsageMax) / (1024 * 1024 * 1024),
		}

		// GPU usage (populated when Prometheus/DCGM provider is active)
		if m.GPUUsageAvg != nil {
			row.UsageGPUAvg = m.GPUUsageAvg
		}
		if m.GPUUsageMax != nil {
			row.UsageGPUMax = m.GPUUsageMax
		}
		if m.GPUMemAvg != nil {
			v := float64(*m.GPUMemAvg) / (1024 * 1024 * 1024) // Bytes → GB
			row.UsageGPUMemAvg = &v
		}
		if m.GPUMemMax != nil {
			v := float64(*m.GPUMemMax) / (1024 * 1024 * 1024)
			row.UsageGPUMemMax = &v
		}

		rows = append(rows, row)
	}

	return p.DB.BatchInsertNodesUsage(ctx, rows)
}

func (p *Processor) processPods(ctx context.Context, r io.Reader, clusterID string, ts time.Time, category string) error {
	// 1. Metadata
	if category == "costmetadata" {
		var pods []models.Pod
		if err := json.NewDecoder(r).Decode(&pods); err != nil {
			return fmt.Errorf("json decode failed: %w", err)
		}
		return p.DB.UpsertPodsRegistry(ctx, clusterID, pods)
	}

	// 2. Metrics - USAGE ONLY
	var metrics []models.PodMetrics
	if err := json.NewDecoder(r).Decode(&metrics); err != nil {
		return fmt.Errorf("json decode failed: %w", err)
	}

	if len(metrics) == 0 {
		return nil
	}

	var rows []storage.PodUsageRow
	for _, m := range metrics {
		row := storage.PodUsageRow{
			Timestamp:   ts,
			ClusterID:   clusterID,
			UID:         m.UID,
			UsageCPUAvg: m.CPUUsageAvg / 1000.0, // millicores → cores
			UsageCPUMax: m.CPUUsageMax / 1000.0,
			UsageRAMAvg: float64(m.MemUsageAvg) / (1024 * 1024 * 1024), // Bytes → GB
			UsageRAMMax: float64(m.MemUsageMax) / (1024 * 1024 * 1024),
		}

		// GPU usage (populated when Prometheus/DCGM provider is active)
		if m.GPUUsageAvg != nil {
			row.UsageGPUAvg = m.GPUUsageAvg
		}
		if m.GPUUsageMax != nil {
			row.UsageGPUMax = m.GPUUsageMax
		}
		if m.GPUMemAvg != nil {
			v := float64(*m.GPUMemAvg) / (1024 * 1024 * 1024) // Bytes → GB
			row.UsageGPUMemAvg = &v
		}
		if m.GPUMemMax != nil {
			v := float64(*m.GPUMemMax) / (1024 * 1024 * 1024)
			row.UsageGPUMemMax = &v
		}

		rows = append(rows, row)
	}
	return p.DB.BatchInsertPodsUsage(ctx, rows)
}

func (p *Processor) processPVs(ctx context.Context, r io.Reader, clusterID string, ts time.Time, category string, provider string) error {
	// PVs only support Metadata updates currently
	if category == "metrics" {
		return nil // No usage logic for PVs yet
	}

	var pvs []models.PersistentVolume
	if err := json.NewDecoder(r).Decode(&pvs); err != nil {
		return fmt.Errorf("json decode failed: %w", err)
	}

	// Update Registry ONLY
	return p.DB.UpsertPVsRegistry(ctx, clusterID, pvs)
}

func (p *Processor) processPVCs(ctx context.Context, r io.Reader, clusterID string, ts time.Time) error {
	var pvcs []models.PersistentVolumeClaim
	if err := json.NewDecoder(r).Decode(&pvcs); err != nil {
		return fmt.Errorf("json decode failed: %w", err)
	}

	var rows []storage.PVCMetadataRow
	for _, pvc := range pvcs {
		var delTime *time.Time
		if pvc.DeletionTime != nil {
			t := time.Unix(*pvc.DeletionTime, 0)
			delTime = &t
		}
		labelsBytes, _ := json.Marshal(pvc.Labels)
		rows = append(rows, storage.PVCMetadataRow{
			ClusterID:    clusterID,
			UID:          pvc.UID,
			Name:         pvc.Name,
			Namespace:    pvc.Namespace,
			VolumeName:   pvc.VolumeName,
			CreatedAt:    time.Unix(pvc.CreationTime, 0),
			LastSeen:     ts,
			DeletionTime: delTime,
			Labels:       labelsBytes,
		})
	}

	return p.DB.BatchUpsertPVCs(ctx, rows)
}

func (p *Processor) processLBs(ctx context.Context, r io.Reader, clusterID string, ts time.Time, category string, provider string) error {
	if category == "metrics" {
		return nil
	}

	var lbs []models.LoadBalancer
	if err := json.NewDecoder(r).Decode(&lbs); err != nil {
		return fmt.Errorf("json decode failed: %w", err)
	}

	// Update Registry ONLY
	return p.DB.UpsertLBsRegistry(ctx, clusterID, lbs)
}
