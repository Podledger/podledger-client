package metrics

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/podledger/podledger/pkg/models"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	metricsclient "k8s.io/metrics/pkg/client/clientset/versioned"
)

// K8sMetricsProvider collects metrics from Kubernetes Metrics Server
type K8sMetricsProvider struct {
	client      metricsclient.Interface
	sampleFreq  time.Duration
	samples     map[string][]sample // uid or key -> samples (pods)
	nodeSamples map[string][]sample // uid or key -> samples (nodes)
	mu          sync.Mutex
	stopCh      chan struct{}
}

type sample struct {
	timestamp time.Time
	cpu       int64 // millicores
	memory    int64 // bytes
}

// NewK8sMetricsProvider creates a new K8s metrics provider
func NewK8sMetricsProvider(config *rest.Config, sampleFreq time.Duration) (*K8sMetricsProvider, error) {
	client, err := metricsclient.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("failed to create metrics client: %w", err)
	}

	if sampleFreq <= 0 {
		sampleFreq = time.Minute
	}

	return &K8sMetricsProvider{
		client:      client,
		sampleFreq:  sampleFreq,
		samples:     make(map[string][]sample),
		nodeSamples: make(map[string][]sample),
		stopCh:      make(chan struct{}),
	}, nil
}

// Start begins the sampling loop
func (p *K8sMetricsProvider) Start() {
	ticker := time.NewTicker(p.sampleFreq)
	defer ticker.Stop()

	log.Println("Starting K8s Metrics Provider sampling loop...")

	for {
		select {
		case <-ticker.C:
			if err := p.collectSamples(); err != nil {
				log.Printf("Error collecting metrics samples: %v", err)
			}
		case <-p.stopCh:
			return
		}
	}
}

// Stop stops the sampling loop
func (p *K8sMetricsProvider) Stop() {
	close(p.stopCh)
}

// collectSamples fetches current metrics for all pods and nodes and stores them
func (p *K8sMetricsProvider) collectSamples() error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// List metrics for all pods in all namespaces
	podMetricsList, err := p.client.MetricsV1beta1().PodMetricses(metav1.NamespaceAll).List(ctx, metav1.ListOptions{})
	if err != nil {
		return fmt.Errorf("failed to list pod metrics: %w", err)
	}

	// List metrics for all nodes
	nodeMetricsList, err := p.client.MetricsV1beta1().NodeMetricses().List(ctx, metav1.ListOptions{})
	if err != nil {
		return fmt.Errorf("failed to list node metrics: %w", err)
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	now := time.Now()

	// Store Pod Metrics
	for _, m := range podMetricsList.Items {
		var totalCPU, totalMem int64
		for _, c := range m.Containers {
			totalCPU += c.Usage.Cpu().MilliValue()
			totalMem += c.Usage.Memory().Value()
		}

		key := m.Namespace + "/" + m.Name
		p.samples[key] = append(p.samples[key], sample{
			timestamp: now,
			cpu:       totalCPU,
			memory:    totalMem,
		})
	}

	// Store Node Metrics
	for _, m := range nodeMetricsList.Items {
		cpu := m.Usage.Cpu().MilliValue()
		mem := m.Usage.Memory().Value()

		// Key for nodes: Node Name (which we map to UID later)
		key := m.Name
		p.nodeSamples[key] = append(p.nodeSamples[key], sample{
			timestamp: now,
			cpu:       cpu,
			memory:    mem,
		})
	}

	// Prune old samples (both pods and nodes)
	cutoff := now.Add(-15 * time.Minute)

	for key, samples := range p.samples {
		var valid []sample
		for _, s := range samples {
			if s.timestamp.After(cutoff) {
				valid = append(valid, s)
			}
		}
		p.samples[key] = valid
	}

	for key, samples := range p.nodeSamples {
		var valid []sample
		for _, s := range samples {
			if s.timestamp.After(cutoff) {
				valid = append(valid, s)
			}
		}
		p.nodeSamples[key] = valid
	}

	return nil
}

// GetPodMetrics aggregates stored samples for the requested pods
func (p *K8sMetricsProvider) GetPodMetrics(ctx context.Context, pods []*models.Pod) (map[string]models.PodMetrics, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	result := make(map[string]models.PodMetrics)
	windowStart := time.Now().Add(-5 * time.Minute) // Approximate window

	for _, pod := range pods {
		key := pod.Namespace + "/" + pod.Name
		samples, ok := p.samples[key]
		if !ok || len(samples) == 0 {
			continue
		}

		// Aggregate
		var sumCPU, maxCPU, sumMem, maxMem int64
		var count int64

		for _, s := range samples {
			if s.timestamp.After(windowStart) {
				sumCPU += s.cpu
				sumMem += s.memory
				if s.cpu > maxCPU {
					maxCPU = s.cpu
				}
				if s.memory > maxMem {
					maxMem = s.memory
				}
				count++
			}
		}

		if count > 0 {
			result[pod.UID] = models.PodMetrics{
				UID:         pod.UID,
				CPUUsageAvg: float64(sumCPU) / float64(count),
				CPUUsageMax: float64(maxCPU),
				MemUsageAvg: sumMem / count,
				MemUsageMax: maxMem,
			}
		}
	}

	return result, nil
}

// GetNodeMetrics aggregates stored samples for the requested nodes
func (p *K8sMetricsProvider) GetNodeMetrics(ctx context.Context, nodes []*models.Node) (map[string]models.NodeMetrics, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	result := make(map[string]models.NodeMetrics)
	windowStart := time.Now().Add(-5 * time.Minute) // Approximate window

	for _, node := range nodes {
		// Key is Node Name
		key := node.Name
		samples, ok := p.nodeSamples[key]
		if !ok || len(samples) == 0 {
			continue
		}

		// Aggregate
		var sumCPU, maxCPU, sumMem, maxMem int64
		var count int64

		for _, s := range samples {
			if s.timestamp.After(windowStart) {
				sumCPU += s.cpu
				sumMem += s.memory
				if s.cpu > maxCPU {
					maxCPU = s.cpu
				}
				if s.memory > maxMem {
					maxMem = s.memory
				}
				count++
			}
		}

		if count > 0 {
			result[node.UID] = models.NodeMetrics{
				UID:         node.UID,
				CPUUsageAvg: float64(sumCPU) / float64(count),
				CPUUsageMax: float64(maxCPU),
				MemUsageAvg: sumMem / count,
				MemUsageMax: maxMem,
				// GPU metrics not available from K8s Metrics Server
			}
		}
	}

	return result, nil
}
