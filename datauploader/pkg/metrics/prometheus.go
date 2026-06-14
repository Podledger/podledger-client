package metrics

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/podledger/podledger/pkg/models"
	"github.com/prometheus/client_golang/api"
	v1 "github.com/prometheus/client_golang/api/prometheus/v1"
	"github.com/prometheus/common/model"
)

// PrometheusProvider collects metrics from Prometheus
type PrometheusProvider struct {
	client v1.API
}

// NewPrometheusProvider creates a new Prometheus provider
func NewPrometheusProvider(url string) (*PrometheusProvider, error) {
	client, err := api.NewClient(api.Config{
		Address: url,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create prometheus client: %w", err)
	}

	return &PrometheusProvider{
		client: v1.NewAPI(client),
	}, nil
}

func (p *PrometheusProvider) Start() {
	// No-op: Prometheus provider queries on demand
}

func (p *PrometheusProvider) Stop() {
	// No-op
}

// GetPodMetrics fetches usage metrics for the given pods
func (p *PrometheusProvider) GetPodMetrics(ctx context.Context, pods []*models.Pod) (map[string]models.PodMetrics, error) {
	result := make(map[string]models.PodMetrics)

	// Pre-fill result map with UIDs and map "namespace/name" to Pod
	podMap := make(map[string]*models.Pod)
	for _, pod := range pods {
		key := pod.Namespace + "/" + pod.Name
		podMap[key] = pod
		result[pod.UID] = models.PodMetrics{UID: pod.UID}
	}

	// Helper to run query and update results
	runQuery := func(query string, updateFunc func(*models.PodMetrics, float64)) error {
		val, warnings, err := p.client.Query(ctx, query, time.Now())
		if err != nil {
			return err
		}
		if len(warnings) > 0 {
			log.Printf("Prometheus query warnings: %v", warnings)
		}

		vector, ok := val.(model.Vector)
		if !ok {
			return fmt.Errorf("unexpected result type: %T", val)
		}

		for _, sample := range vector {
			podName := string(sample.Metric["pod"])
			namespace := string(sample.Metric["namespace"])

			if podName == "" || namespace == "" {
				continue
			}

			key := namespace + "/" + podName
			if pod, exists := podMap[key]; exists {
				m := result[pod.UID]
				updateFunc(&m, float64(sample.Value))
				result[pod.UID] = m
			}
		}
		return nil
	}

	// 1. CPU Avg (millicores)
	err := runQuery(`avg by (namespace, pod) (rate(container_cpu_usage_seconds_total{pod!=""}[5m])) * 1000`,
		func(m *models.PodMetrics, v float64) { m.CPUUsageAvg = v })
	if err != nil {
		log.Printf("Error querying CPU Avg: %v", err)
	}

	// 2. CPU Max (millicores)
	err = runQuery(`max_over_time(sum by (namespace, pod) (rate(container_cpu_usage_seconds_total{pod!=""}[1m]))[5m:30s]) * 1000`,
		func(m *models.PodMetrics, v float64) { m.CPUUsageMax = v })
	if err != nil {
		// Log but don't fail, maybe complex query issue
	}

	// 3. Memory Avg (bytes)
	runQuery(`avg_over_time(sum by (namespace, pod) (container_memory_working_set_bytes{pod!=""})[5m:30s])`,
		func(m *models.PodMetrics, v float64) { m.MemUsageAvg = int64(v) })

	// 4. Memory Max (bytes)
	runQuery(`max_over_time(sum by (namespace, pod) (container_memory_working_set_bytes{pod!=""})[5m:30s])`,
		func(m *models.PodMetrics, v float64) { m.MemUsageMax = int64(v) })

	// 5. GPU Metrics (DCGM)
	// Try Average GPU Util
	err = runQuery(`avg_over_time(sum by (namespace, pod) (DCGM_FI_DEV_GPU_UTIL)[5m:30s])`,
		func(m *models.PodMetrics, v float64) {
			vFloat := v
			m.GPUUsageAvg = &vFloat
		})

	// Only proceed with other GPU metrics if the first one likely succeeded (or just try all)
	if err == nil {
		// Max GPU Util
		runQuery(`max_over_time(sum by (namespace, pod) (DCGM_FI_DEV_GPU_UTIL)[5m:30s])`,
			func(m *models.PodMetrics, v float64) {
				vFloat := v
				m.GPUUsageMax = &vFloat
			})

		// Memory Avg
		runQuery(`avg_over_time(sum by (namespace, pod) (DCGM_FI_DEV_FB_USED)[5m:30s]) * 1024 * 1024`,
			func(m *models.PodMetrics, v float64) {
				vInt := int64(v)
				m.GPUMemAvg = &vInt
			})

		// Memory Max
		runQuery(`max_over_time(sum by (namespace, pod) (DCGM_FI_DEV_FB_USED)[5m:30s]) * 1024 * 1024`,
			func(m *models.PodMetrics, v float64) {
				vInt := int64(v)
				m.GPUMemMax = &vInt
			})
	}

	return result, nil
}

// GetNodeMetrics fetches usage metrics for the given nodes
func (p *PrometheusProvider) GetNodeMetrics(ctx context.Context, nodes []*models.Node) (map[string]models.NodeMetrics, error) {
	result := make(map[string]models.NodeMetrics)

	nodeMap := make(map[string]*models.Node)
	for _, node := range nodes {
		nodeMap[node.Name] = node
		result[node.UID] = models.NodeMetrics{UID: node.UID}
	}

	runQuery := func(query string, updateFunc func(*models.NodeMetrics, float64)) error {
		val, warnings, err := p.client.Query(ctx, query, time.Now())
		if err != nil {
			return err
		}
		if len(warnings) > 0 {
			log.Printf("Prometheus query warnings: %v", warnings)
		}
		vector, ok := val.(model.Vector)
		if !ok {
			return fmt.Errorf("unexpected result type: %T", val)
		}

		for _, sample := range vector {
			nodeName := string(sample.Metric["node"])
			if nodeName == "" {
				nodeName = string(sample.Metric["instance"])
				// Basic stripping of port if present (e.g., node1:9100)
				// Not doing regex here for simplicity, assuming node label is preferred
			}

			if node, exists := nodeMap[nodeName]; exists {
				m := result[node.UID]
				updateFunc(&m, float64(sample.Value))
				result[node.UID] = m
			}
		}
		return nil
	}

	// 1. CPU Avg
	runQuery(`sum by (node) (rate(node_cpu_seconds_total{mode!="idle"}[5m])) * 1000`,
		func(m *models.NodeMetrics, v float64) { m.CPUUsageAvg = v })

	// CPU Max
	runQuery(`max_over_time(sum by (node) (rate(node_cpu_seconds_total{mode!="idle"}[1m]))[5m:30s]) * 1000`,
		func(m *models.NodeMetrics, v float64) { m.CPUUsageMax = v })

	// 2. Memory Avg
	runQuery(`avg_over_time((node_memory_MemTotal_bytes - node_memory_MemAvailable_bytes)[5m:30s])`,
		func(m *models.NodeMetrics, v float64) { m.MemUsageAvg = int64(v) })

	// Memory Max
	runQuery(`max_over_time((node_memory_MemTotal_bytes - node_memory_MemAvailable_bytes)[5m:30s])`,
		func(m *models.NodeMetrics, v float64) { m.MemUsageMax = int64(v) })

	// 3. GPU Metrics (DCGM)
	// GPU Avg
	err := runQuery(`avg_over_time(avg by (node) (DCGM_FI_DEV_GPU_UTIL)[5m:30s])`,
		func(m *models.NodeMetrics, v float64) {
			vFloat := v
			m.GPUUsageAvg = &vFloat
		})

	if err == nil {
		// GPU Max
		runQuery(`max_over_time(avg by (node) (DCGM_FI_DEV_GPU_UTIL)[5m:30s])`,
			func(m *models.NodeMetrics, v float64) {
				vFloat := v
				m.GPUUsageMax = &vFloat
			})

		// GPU Mem Avg
		runQuery(`avg_over_time(sum by (node) (DCGM_FI_DEV_FB_USED)[5m:30s]) * 1024 * 1024`,
			func(m *models.NodeMetrics, v float64) {
				vInt := int64(v)
				m.GPUMemAvg = &vInt
			})

		// GPU Mem Max
		runQuery(`max_over_time(sum by (node) (DCGM_FI_DEV_FB_USED)[5m:30s]) * 1024 * 1024`,
			func(m *models.NodeMetrics, v float64) {
				vInt := int64(v)
				m.GPUMemMax = &vInt
			})
	}

	return result, nil
}
