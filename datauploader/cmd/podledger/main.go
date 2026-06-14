package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/podledger/podledger/pkg/metrics"
	"github.com/podledger/podledger/pkg/reconciler"
	"github.com/podledger/podledger/pkg/snapshot"
	"github.com/podledger/podledger/pkg/storage"
	"github.com/podledger/podledger/pkg/uploader"
	"github.com/podledger/podledger/pkg/watchers"
)

func main() {
	log.Println("Starting Podledger Kubernetes Client...")

	// Get configuration from environment
	dataDir := getEnv("DATA_DIR", "/data")
	clusterName := getEnv("CLUSTER_NAME", "default-cluster")
	cloudProvider := getEnv("CLOUD_PROVIDER", "local")
	snapshotInterval := getEnvDuration("SNAPSHOT_INTERVAL", 5*time.Minute)

	// Create Kubernetes client
	clientset, kubeConfig, err := createKubernetesClient()
	if err != nil {
		log.Fatalf("Failed to create Kubernetes client: %v", err)
	}

	// Auto-detect cluster name from node labels if not explicitly configured
	if clusterName == "default-cluster" {
		if detected := detectClusterName(clientset); detected != "" {
			clusterName = detected
			log.Printf("Auto-detected cluster name: %s", clusterName)
		} else {
			log.Printf("Warning: CLUSTER_NAME not set and auto-detection failed. Using default: %s", clusterName)
		}
	}
	log.Printf("Using cluster name: %s", clusterName)

	// Initialize local storage
	store, err := storage.NewLocalStorage(dataDir)
	if err != nil {
		log.Fatalf("Failed to initialize storage: %v", err)
	}

	// Create context for graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Run reconciliation on startup with deletion detection
	log.Println("Running initial reconciliation...")
	rec := reconciler.NewReconciler(clientset, store)
	if err := rec.ReconcileWithDeletionDetection(ctx); err != nil {
		log.Printf("Warning: Reconciliation failed: %v", err)
	}

	// Create cloud uploader
	var cloudUploader uploader.Uploader
	if cloudProvider != "local" {
		cloudUploader, err = createUploader(ctx, cloudProvider)
		if err != nil {
			log.Fatalf("Failed to create cloud uploader: %v", err)
		}
		log.Printf("Using cloud provider: %s", cloudProvider)
	} else {
		log.Println("Running in local mode (no cloud uploads)")
	}

	// Initialize Metrics Provider
	metricsProviderType := getEnv("METRICS_PROVIDER", "metrics-server")
	var metricsProvider metrics.Provider
	var errMetrics error

	if metricsProviderType == "prometheus" {
		promURL := getEnv("PROMETHEUS_URL", "")
		if promURL == "" {
			log.Fatal("PROMETHEUS_URL must be set when METRICS_PROVIDER is prometheus")
		}
		metricsProvider, errMetrics = metrics.NewPrometheusProvider(promURL)
	} else {
		// Default to K8s Metrics Server
		sampleInterval := getEnvDuration("METRICS_SAMPLE_INTERVAL", time.Minute)
		var k8sMetrics *metrics.K8sMetricsProvider
		k8sMetrics, errMetrics = metrics.NewK8sMetricsProvider(kubeConfig, sampleInterval)
		if errMetrics == nil {
			go k8sMetrics.Start() // Start local sampling
			metricsProvider = k8sMetrics
		}
	}

	if errMetrics != nil {
		log.Printf("Warning: Failed to initialize metrics provider: %v. Metrics will be disabled.", errMetrics)
		// Fallback to no-op or handle downstream. Should we fail?
		// For now simple warning
	}

	// Start watchers
	log.Println("Starting resource watchers...")

	nodeWatcher := watchers.NewNodeWatcher(clientset, store)
	go nodeWatcher.Start()

	podWatcher := watchers.NewPodWatcher(clientset, store)
	go podWatcher.Start()

	pvWatcher := watchers.NewPVWatcher(clientset, store)
	go pvWatcher.Start()

	pvcWatcher := watchers.NewPVCWatcher(clientset, store)
	go pvcWatcher.Start()

	lbWatcher := watchers.NewLBWatcher(clientset, store)
	go lbWatcher.Start()

	// Start snapshot manager if cloud uploader is configured
	if cloudUploader != nil {
		tenantID := getEnv("TENANT_ID", "default-tenant")
		snapshotMgr := snapshot.NewSnapshotManager(store, cloudUploader, metricsProvider, tenantID, clusterName, snapshotInterval, dataDir)
		go snapshotMgr.Start(ctx)
	}

	// Wait for shutdown signal
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	log.Println("Podledger is running. Press Ctrl+C to exit.")
	<-sigCh

	log.Println("Shutting down gracefully...")
	cancel()

	log.Println("Shutdown complete")
}

// createKubernetesClient creates a Kubernetes client and returns config
func createKubernetesClient() (*kubernetes.Clientset, *rest.Config, error) {
	// Try in-cluster config first
	config, err := rest.InClusterConfig()
	if err != nil {
		// Fall back to kubeconfig
		kubeconfig := os.Getenv("KUBECONFIG")
		if kubeconfig == "" {
			kubeconfig = os.Getenv("HOME") + "/.kube/config"
		}
		config, err = clientcmd.BuildConfigFromFlags("", kubeconfig)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to create config: %w", err)
		}
	}

	clientset, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create clientset: %w", err)
	}

	return clientset, config, nil
}

// createUploader creates a cloud uploader based on provider
func createUploader(ctx context.Context, provider string) (uploader.Uploader, error) {
	switch provider {
	case "azure":
		containerName := os.Getenv("AZURE_CONTAINER_NAME")
		accountName := os.Getenv("AZURE_STORAGE_ACCOUNT")

		if containerName == "" {
			return nil, fmt.Errorf("AZURE_CONTAINER_NAME must be set")
		}
		if accountName == "" {
			return nil, fmt.Errorf("AZURE_STORAGE_ACCOUNT must be set")
		}
		return uploader.NewAzureUploader(accountName, containerName)

	case "gcp":
		bucketName := os.Getenv("GCP_BUCKET_NAME")
		if bucketName == "" {
			return nil, fmt.Errorf("GCP_BUCKET_NAME must be set")
		}
		return uploader.NewGCPUploader(ctx, bucketName)

	case "aws":
		bucketName := os.Getenv("AWS_BUCKET_NAME")
		if bucketName == "" {
			return nil, fmt.Errorf("AWS_BUCKET_NAME must be set")
		}
		return uploader.NewAWSUploader(ctx, bucketName)

	case "local-upload":
		uploadDir := os.Getenv("LOCAL_UPLOAD_DIR")
		if uploadDir == "" {
			uploadDir = "/data/uploads"
		}
		log.Printf("Using local uploader with directory: %s", uploadDir)
		return uploader.NewLocalUploader(uploadDir)

	default:
		return nil, fmt.Errorf("unsupported cloud provider: %s", provider)
	}
}

// getEnv gets an environment variable with a default value
func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

// getEnvDuration gets a duration from environment variable
func getEnvDuration(key string, defaultValue time.Duration) time.Duration {
	if value := os.Getenv(key); value != "" {
		if duration, err := time.ParseDuration(value); err == nil {
			return duration
		}
	}
	return defaultValue
}

// detectClusterName attempts to auto-detect the cluster name from node labels.
// Cloud providers stamp well-known labels on node objects:
//   - EKS: alpha.eksctl.io/cluster-name, eks.amazonaws.com/cluster-name
//   - GKE: cloud.google.com/gke-nodepool (cluster name from providerID)
//   - AKS: kubernetes.azure.com/cluster
func detectClusterName(clientset *kubernetes.Clientset) string {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	nodes, err := clientset.CoreV1().Nodes().List(ctx, metav1.ListOptions{Limit: 1})
	if err != nil || len(nodes.Items) == 0 {
		log.Printf("Warning: Could not list nodes for cluster name detection: %v", err)
		return ""
	}

	node := nodes.Items[0]
	labels := node.Labels

	// EKS labels (most common)
	if name, ok := labels["alpha.eksctl.io/cluster-name"]; ok && name != "" {
		return name
	}
	if name, ok := labels["eks.amazonaws.com/cluster-name"]; ok && name != "" {
		return name
	}

	// AKS label
	if name, ok := labels["kubernetes.azure.com/cluster"]; ok && name != "" {
		return name
	}

	// GKE: cluster name is not in labels directly, but can be extracted from providerID
	// providerID format: gce://PROJECT/ZONE/INSTANCE_NAME
	// The cluster name is often in the instance name pattern: gke-CLUSTER-NAME-pool-xxx
	providerID := node.Spec.ProviderID
	if strings.HasPrefix(providerID, "gce://") {
		// Try to extract from instance name: gke-CLUSTERNAME-default-pool-xxxx
		parts := strings.Split(providerID, "/")
		if len(parts) >= 4 {
			instanceName := parts[len(parts)-1]
			if strings.HasPrefix(instanceName, "gke-") {
				// Instance name format: gke-<cluster-name>-<pool>-<hash>
				// Strip "gke-" prefix, then take everything before the last two segments
				stripped := strings.TrimPrefix(instanceName, "gke-")
				segs := strings.Split(stripped, "-")
				if len(segs) > 2 {
					// Rejoin everything except the last 2 segments (pool hash)
					clusterName := strings.Join(segs[:len(segs)-2], "-")
					if clusterName != "" {
						return clusterName
					}
				}
			}
		}
	}

	// EKS providerID fallback: aws:///ZONE/INSTANCE_ID (no cluster name)
	// Try node name — in EKS it's the private DNS name, not helpful
	// Try annotations
	if name, ok := node.Annotations["cluster-name"]; ok && name != "" {
		return name
	}

	return ""
}
