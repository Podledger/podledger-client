package metrics

import (
	"context"

	"github.com/podledger/podledger/pkg/models"
)

// Provider defines the interface for collecting pod usage metrics
type Provider interface {
	// GetPodMetrics fetches usage metrics for the given pods over the specified window
	GetPodMetrics(ctx context.Context, pods []*models.Pod) (map[string]models.PodMetrics, error)

	// GetNodeMetrics fetches usage metrics for the given nodes over the specified window
	GetNodeMetrics(ctx context.Context, nodes []*models.Node) (map[string]models.NodeMetrics, error)
}
