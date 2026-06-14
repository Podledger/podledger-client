package pricing

import (
	"context"

	"github.com/podledger/podledger-ingester/pkg/storage"
)

// Provider retrieves pricing data for a Cloud Provider
type Provider interface {
	Name() string
	Fetch(ctx context.Context, regions []string) ([]storage.PricingRow, error)
}
