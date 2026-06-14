package pricing

import (
	"context"
	"log"
	"time"

	"github.com/podledger/podledger-ingester/pkg/storage"
)

type Worker struct {
	db        *storage.DB
	providers []Provider
	triggerCh chan struct{}
}

func NewWorker(db *storage.DB, providers ...Provider) *Worker {
	return &Worker{
		db:        db,
		providers: providers,
		triggerCh: make(chan struct{}, 1),
	}
}

// TriggerSync requests an immediate pricing synchronization
func (w *Worker) TriggerSync() {
	select {
	case w.triggerCh <- struct{}{}:
	default:
		// Sync already pending
	}
}

// Start runs the periodic pricing sync
func (w *Worker) Start(ctx context.Context) {
	log.Println("Starting Pricing Worker...")

	// Run immediately on start
	w.syncAll(ctx)

	// Then every 12 hours
	ticker := time.NewTicker(12 * time.Hour)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			w.syncAll(ctx)
		case <-w.triggerCh:
			log.Println("Pricing Sync Triggered: New Region Detected")
			w.syncAll(ctx)
		case <-ctx.Done():
			return
		}
	}
}

func (w *Worker) syncAll(ctx context.Context) {
	for _, p := range w.providers {
		log.Printf("Syncing pricing for provider: %s", p.Name())

		// Optimize: Get active regions for this provider
		regions, err := w.db.GetUniqueClusterRegions(ctx, p.Name())
		if err != nil {
			log.Printf("Warning: Failed to fetch regions for %s: %v. Proceeding without filter.", p.Name(), err)
			regions = nil // Fetch all/default
		}
		if len(regions) > 0 {
			log.Printf("Filtering %s pricing for regions: %v", p.Name(), regions)
		} else {
			log.Printf("No active regions found for %s, fetching full/default catalog.", p.Name())
		}

		rows, err := p.Fetch(ctx, regions)
		if err != nil {
			log.Printf("Failed to fetch pricing for %s: %v", p.Name(), err)
			continue
		}

		if len(rows) == 0 {
			log.Printf("No pricing data returned for %s", p.Name())
			continue
		}

		if err := w.db.BatchUpsertPricing(ctx, rows); err != nil {
			log.Printf("Failed to upsert pricing for %s: %v", p.Name(), err)
			continue
		}

		log.Printf("Successfully updated %d SKUs for %s", len(rows), p.Name())
	}
}
