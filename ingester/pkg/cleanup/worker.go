package cleanup

import (
	"context"
	"log"
	"time"

	"github.com/podledger/podledger-ingester/pkg/storage"
)

// Worker runs periodic cleanup tasks
type Worker struct {
	DB            *storage.DB
	RetentionDays int
	Interval      time.Duration
}

// NewWorker creates a cleanup worker
func NewWorker(db *storage.DB, retentionDays int) *Worker {
	if retentionDays <= 0 {
		retentionDays = 30 // Default
	}
	return &Worker{
		DB:            db,
		RetentionDays: retentionDays,
		Interval:      24 * time.Hour, // Run once a day
	}
}

// Start begins the background cleanup loop
func (w *Worker) Start(ctx context.Context) {
	log.Printf("Cleanup Worker started (Retention: %d days, Interval: %s)", w.RetentionDays, w.Interval)

	// Run once immediately on start (optional, but good for testing)
	if err := w.DB.CleanupRegistry(ctx, w.RetentionDays); err != nil {
		log.Printf("Cleanup failed on startup: %v", err)
	}

	ticker := time.NewTicker(w.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if err := w.DB.CleanupRegistry(ctx, w.RetentionDays); err != nil {
				log.Printf("Cleanup failed: %v", err)
			}
		case <-ctx.Done():
			log.Println("Cleanup Worker stopping...")
			return
		}
	}
}
