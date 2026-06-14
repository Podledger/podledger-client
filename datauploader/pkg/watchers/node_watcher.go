package watchers

import (
	"fmt"
	"log"
	"reflect"
	"regexp"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"

	"github.com/podledger/podledger/pkg/models"
	"github.com/podledger/podledger/pkg/storage"
)

// NodeWatcher watches Kubernetes nodes and updates storage
type NodeWatcher struct {
	clientset *kubernetes.Clientset
	storage   *storage.LocalStorage
	stopCh    chan struct{}
}

// NewNodeWatcher creates a new node watcher
func NewNodeWatcher(clientset *kubernetes.Clientset, storage *storage.LocalStorage) *NodeWatcher {
	return &NodeWatcher{
		clientset: clientset,
		storage:   storage,
		stopCh:    make(chan struct{}),
	}
}

// Start begins watching nodes
func (nw *NodeWatcher) Start() {
	watchlist := cache.NewListWatchFromClient(
		nw.clientset.CoreV1().RESTClient(),
		"nodes",
		corev1.NamespaceAll,
		fields.Everything(),
	)

	_, controller := cache.NewInformer(
		watchlist,
		&corev1.Node{},
		time.Second*0,
		cache.ResourceEventHandlerFuncs{
			AddFunc:    nw.onAdd,
			UpdateFunc: nw.onUpdate,
			DeleteFunc: nw.onDelete,
		},
	)

	log.Println("Starting Node watcher...")
	controller.Run(nw.stopCh)
}

// Stop stops the watcher
func (nw *NodeWatcher) Stop() {
	close(nw.stopCh)
}

func (nw *NodeWatcher) onAdd(obj interface{}) {
	node := obj.(*corev1.Node)
	model := nw.buildNodeModel(node, false)
	nw.storage.UpsertNode(model)
	log.Printf("Node added: %s", model.Name)
}

func (nw *NodeWatcher) onUpdate(oldObj, newObj interface{}) {
	oldNode := oldObj.(*corev1.Node)
	newNode := newObj.(*corev1.Node)

	oldModel := nw.buildNodeModel(oldNode, false)
	newModel := nw.buildNodeModel(newNode, false)

	// Optimization: Only update if the cost model has actually changed
	// This ignores frequent updates like HeartbeatTime or unrelated status changes
	if !reflect.DeepEqual(oldModel, newModel) {
		nw.storage.UpsertNode(newModel)
		log.Printf("Node updated: %s", newModel.Name)
	}
}

func (nw *NodeWatcher) onDelete(obj interface{}) {
	node := obj.(*corev1.Node)
	model := nw.buildNodeModel(node, true)
	nw.storage.UpsertNode(model)
	log.Printf("Node deleted: %s", model.Name)
}

func (nw *NodeWatcher) buildNodeModel(node *corev1.Node, deleted bool) *models.Node {
	nodeModel := &models.Node{
		UID:           string(node.UID),
		Name:          node.Name,
		CreationTime:  node.CreationTimestamp.Unix(),
		ProviderID:    node.Spec.ProviderID,
		OS:            extractOS(node),
		OSImage:       node.Status.NodeInfo.OSImage,
		KernelVersion: node.Status.NodeInfo.KernelVersion,
		Labels:        node.Labels,
	}

	// Set deletion time if deleted
	if deleted || !node.DeletionTimestamp.IsZero() {
		deletionTime := time.Now().Unix()
		if !node.DeletionTimestamp.IsZero() {
			deletionTime = node.DeletionTimestamp.Unix()
		}
		nodeModel.DeletionTime = &deletionTime
	}

	// Extract instance type from labels
	if instanceType, ok := node.Labels["node.kubernetes.io/instance-type"]; ok {
		nodeModel.InstanceType = instanceType
	} else if instanceType, ok := node.Labels["beta.kubernetes.io/instance-type"]; ok {
		nodeModel.InstanceType = instanceType
	}

	// Extract node family from instance type
	nodeModel.NodeFamily = extractNodeFamily(nodeModel.InstanceType)

	// Extract zone and region
	if zone, ok := node.Labels["topology.kubernetes.io/zone"]; ok {
		nodeModel.Zone = zone
	} else if zone, ok := node.Labels["failure-domain.beta.kubernetes.io/zone"]; ok {
		nodeModel.Zone = zone
	}

	if region, ok := node.Labels["topology.kubernetes.io/region"]; ok {
		nodeModel.Region = region
	} else if region, ok := node.Labels["failure-domain.beta.kubernetes.io/region"]; ok {
		nodeModel.Region = region
	}

	// Check if spot instance
	nodeModel.Spot = isSpotInstance(node)

	// Extract capacity and allocatable resources
	if cpu := node.Status.Capacity[corev1.ResourceCPU]; !cpu.IsZero() {
		nodeModel.CPUCapacity = cpu.MilliValue()
	}
	if memory := node.Status.Capacity[corev1.ResourceMemory]; !memory.IsZero() {
		nodeModel.MemoryCapacity = memory.Value() / 1024 // Convert to KB
	}
	if cpu := node.Status.Allocatable[corev1.ResourceCPU]; !cpu.IsZero() {
		nodeModel.CPUAllocatable = cpu.MilliValue()
	}
	if memory := node.Status.Allocatable[corev1.ResourceMemory]; !memory.IsZero() {
		nodeModel.MemoryAllocatable = memory.Value() / 1024 // Convert to KB
	}

	// Extract GPU capacity and allocatable
	gpuCap, gpuMemCap := extractNodeGPUInfo(node.Status.Capacity, node.Labels, nodeModel.InstanceType)
	nodeModel.GPUCapacity = gpuCap
	nodeModel.GPUMemoryCapacity = gpuMemCap

	gpuAlloc, gpuMemAlloc := extractNodeGPUInfo(node.Status.Allocatable, node.Labels, nodeModel.InstanceType)
	nodeModel.GPUAllocatable = gpuAlloc
	nodeModel.GPUMemoryAllocatable = gpuMemAlloc

	// Extract GPU type (for GCP GPU pricing)
	if gpuCap > 0 {
		nodeModel.GPUType = extractGPUType(node.Labels, nodeModel.InstanceType, nodeModel.ProviderID)
	}

	// Extract storage information
	if ephemeralStorage := node.Status.Capacity[corev1.ResourceEphemeralStorage]; !ephemeralStorage.IsZero() {
		nodeModel.StorageSize = ephemeralStorage.Value() / 1024 // Convert to KB
	}

	// Extract storage tier from labels (cloud provider specific)
	if storageTier, ok := node.Labels["storageprofile"]; ok {
		nodeModel.DiskType = storageTier
	} else if storageTier, ok := node.Labels["node.kubernetes.io/storage-tier"]; ok {
		nodeModel.DiskType = storageTier
	} else {
		// Infer from instance type or default
		nodeModel.DiskType = inferStorageTier(nodeModel.InstanceType, nodeModel.ProviderID)
	}

	return nodeModel
}

// Helper functions

func extractOS(node *corev1.Node) string {
	if os, ok := node.Labels["kubernetes.io/os"]; ok {
		return strings.Title(os)
	}
	if os, ok := node.Labels["beta.kubernetes.io/os"]; ok {
		return strings.Title(os)
	}
	return "Linux" // Default
}

func extractNodeFamily(instanceType string) string {
	// Extract family from instance type (e.g., "Standard_D4s_v5" -> "Ds")
	// Azure: Standard_D4s_v5 -> Ds
	// AWS: m5.xlarge -> m5
	// GCP: n1-standard-4 -> n1

	if strings.Contains(instanceType, "_") {
		// Azure format
		parts := strings.Split(instanceType, "_")
		if len(parts) >= 2 {
			// Extract letters and 's' if present
			family := parts[1]
			re := regexp.MustCompile(`^([A-Za-z]+s?)`)
			if match := re.FindString(family); match != "" {
				return match
			}
		}
	} else if strings.Contains(instanceType, ".") {
		// AWS format
		parts := strings.Split(instanceType, ".")
		if len(parts) >= 1 {
			return parts[0]
		}
	} else if strings.Contains(instanceType, "-") {
		// GCP format
		parts := strings.Split(instanceType, "-")
		if len(parts) >= 1 {
			return parts[0]
		}
	}

	return instanceType
}

func isSpotInstance(node *corev1.Node) bool {
	// Check various labels that indicate spot/preemptible instances
	labels := node.Labels

	// Azure spot
	if priority, ok := labels["kubernetes.azure.com/scalesetpriority"]; ok && priority == "spot" {
		return true
	}

	// AWS spot
	if lifecycle, ok := labels["node.kubernetes.io/lifecycle"]; ok && lifecycle == "spot" {
		return true
	}
	if capacityType, ok := labels["eks.amazonaws.com/capacityType"]; ok && capacityType == "SPOT" {
		return true
	}
	// Karpenter
	if capacityType, ok := labels["karpenter.sh/capacity-type"]; ok && capacityType == "spot" {
		return true
	}

	// GCP preemptible / spot
	if preemptible, ok := labels["cloud.google.com/gke-preemptible"]; ok && preemptible == "true" {
		return true
	}
	if spot, ok := labels["cloud.google.com/gke-spot"]; ok && spot == "true" {
		return true
	}

	// Check taints
	for _, taint := range node.Spec.Taints {
		if taint.Key == "kubernetes.azure.com/scalesetpriority" && taint.Value == "spot" {
			return true
		}
	}

	return false
}

func inferStorageTier(instanceType, providerID string) string {
	// Infer storage tier based on provider and instance type
	if strings.Contains(providerID, "azure") {
		// Azure instances with 's' typically have premium storage
		if strings.Contains(instanceType, "s_") {
			return "Premium_LRS"
		}
		return "StandardSSD_LRS"
	} else if strings.Contains(providerID, "aws") {
		return "gp3"
	} else if strings.Contains(providerID, "gce") {
		return "pd-standard"
	}

	return "standard"
}

// extractNodeGPUInfo extracts GPU capacity/allocatable count and total memory
func extractNodeGPUInfo(resources corev1.ResourceList, labels map[string]string, instanceType string) (gpuCount int64, gpuMemoryMB int64) {
	// 1. Check for standard NVIDIA GPUs
	if val, ok := resources["nvidia.com/gpu"]; ok && !val.IsZero() {
		count := val.Value()
		gpuCount += count

		// Try to find per-GPU memory from NFD labels
		if memStr, ok := labels["nvidia.com/gpu.memory"]; ok {
			var memMB int64
			if _, err := fmt.Sscanf(memStr, "%d", &memMB); err == nil {
				gpuMemoryMB += count * memMB
			}
		}
	}

	// 2. Check for MIG profiles
	// Map of MIG profile name to memory size in MB
	migProfiles := map[string]int64{
		"nvidia.com/mig-1g.5gb":  5120,
		"nvidia.com/mig-1g.10gb": 10240,
		"nvidia.com/mig-2g.10gb": 10240, // 2 compute, 10gb mem
		"nvidia.com/mig-1g.20gb": 20480,
		"nvidia.com/mig-3g.20gb": 20480,
		"nvidia.com/mig-4g.20gb": 20480,
		"nvidia.com/mig-2g.20gb": 20480,
		"nvidia.com/mig-7g.40gb": 40960,
		"nvidia.com/mig-7g.80gb": 81920,
	}

	for profile, sizeMB := range migProfiles {
		if val, ok := resources[corev1.ResourceName(profile)]; ok && !val.IsZero() {
			count := val.Value()
			// Note: For MIG, we consider each slice as a "GPU unit" for capacity tracking
			// If mixed mode (both full GPU and MIG) is used, this might double count,
			// but usually nodes are exclusive.
			gpuCount += count
			gpuMemoryMB += count * sizeMB
		}
	}

	return
}
