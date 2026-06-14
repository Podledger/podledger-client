package models

// Node represents a Kubernetes node
type Node struct {
	UID               string `json:"uid"`
	Name              string `json:"name"`
	CreationTime      int64  `json:"creation_time"`
	DeletionTime      *int64 `json:"deletion_time"`
	ProviderID        string `json:"provider_id"`
	InstanceType      string `json:"instance_type"`
	NodeFamily        string `json:"node_family"` // Added
	Zone              string `json:"zone"`
	Region            string `json:"region"`
	OS                string `json:"os"`              // Added
	OSImage           string `json:"os_image"`        // Added
	KernelVersion     string `json:"kernel_version"`  // Added
	CapacityCPU       int64  `json:"cpu_capacity"`    // milliCores
	CapacityMemory    int64  `json:"memory_capacity"` // KB (Note: Uploader says KB)
	CapacityGPU       int64  `json:"gpu_capacity"`
	AllocatableCPU    int64  `json:"cpu_allocatable"`    // milliCores (schedulable)
	AllocatableMemory int64  `json:"memory_allocatable"` // KB (schedulable)
	Spot              bool   `json:"spot"`               // Added direct Spot flag
	DiskType          string `json:"disk_type"`          // Boot Disk
	StorageSize       int64  `json:"storage_size"`       // KB

	// Usage Stats (From Metrics Server)
	CPUUsageAvg    *float64 `json:"cpu_usage_avg"`
	CPUUsageMax    *float64 `json:"cpu_usage_max"`
	MemoryUsageAvg *float64 `json:"memory_usage_avg"`
	MemoryUsageMax *float64 `json:"memory_usage_max"`

	Labels map[string]string `json:"labels"`
}

// Pod represents a Kubernetes pod
type Pod struct {
	UID           string   `json:"uid"`
	Name          string   `json:"name"`
	Namespace     string   `json:"namespace"`
	NodeName      string   `json:"node_name"` // potential drift here, check uploader pod model?
	CreationTime  int64    `json:"creation_time"`
	DeletionTime  *int64   `json:"deletion_time"`
	CPURequest    int64    `json:"cpu_request"`    // milliCores
	MemoryRequest int64    `json:"memory_request"` // bytes
	GPURequested  *int     `json:"gpu_requested,omitempty"`
	ClaimedPVCs   []string `json:"volume_names,omitempty"` // Added for Storage Link

	// Usage Stats
	CPUUsageAvg    *float64 `json:"cpu_usage_avg"`
	CPUUsageMax    *float64 `json:"cpu_usage_max"`
	MemoryUsageAvg *float64 `json:"memory_usage_avg"`
	MemoryUsageMax *float64 `json:"memory_usage_max"`

	Labels map[string]string `json:"labels"`
}

// PersistentVolume represents a PV
type PersistentVolume struct {
	UID            string            `json:"uid"`
	Name           string            `json:"name"`
	CreationTime   int64             `json:"creation_time"`
	DeletionTime   *int64            `json:"deletion_time"`
	Capacity       int64             `json:"capacity"` // in KB (Matches uploader)
	Provisioner    string            `json:"provisioner"`
	DiskType       string            `json:"disk_type"`
	IOPS           int               `json:"iops"`
	ThroughputMbps int               `json:"throughput_mbps"`
	ClaimPVCUID    string            `json:"claim_pvc_uid"`
	ClaimNamespace string            `json:"claim_namespace"`
	RedundancyType string            `json:"redundancy_type"`
	AccessTier     string            `json:"access_tier"`
	Region         string            `json:"region"`
	Labels         map[string]string `json:"labels"`
	Status         string            `json:"status"`
}

// PersistentVolumeClaim represents a PVC
type PersistentVolumeClaim struct {
	UID          string            `json:"uid"`
	Name         string            `json:"name"`
	Namespace    string            `json:"namespace"`
	CreationTime int64             `json:"creation_time"`
	DeletionTime *int64            `json:"deletion_time"`
	VolumeName   string            `json:"volume_name"` // Link to PV
	Labels       map[string]string `json:"labels"`
}

// LoadBalancer represents a Kubernetes service of type LoadBalancer (matching uploader)
type LoadBalancer struct {
	UID          string            `json:"uid"`
	SKU          string            `json:"sku"` // e.g. "alb", "nlb", "classic"
	Name         string            `json:"name"`
	CreationTime int64             `json:"creation_time"`
	DeletionTime *int64            `json:"deletion_time"`
	Namespace    string            `json:"namespace"`
	Public       bool              `json:"public"`
	Labels       map[string]string `json:"labels"`
}

// NodeMetrics represents dynamic usage stats (matches datauploader)
type NodeMetrics struct {
	UID string `json:"uid"`

	CPUUsageAvg float64 `json:"cpu_avg_m"`
	CPUUsageMax float64 `json:"cpu_max_m"`

	MemUsageAvg int64 `json:"mem_avg_bytes"`
	MemUsageMax int64 `json:"mem_max_bytes"`

	// GPU usage (if available)
	GPUUsageAvg *float64 `json:"gpu_avg,omitempty"`
	GPUUsageMax *float64 `json:"gpu_max,omitempty"`
	GPUMemAvg   *int64   `json:"gpu_mem_avg_bytes,omitempty"`
	GPUMemMax   *int64   `json:"gpu_mem_max_bytes,omitempty"`
}

// PodMetrics represents dynamic usage stats (matches datauploader)
type PodMetrics struct {
	UID string `json:"uid"`

	// CPU usage (millicores)
	CPUUsageAvg float64 `json:"cpu_avg_m"`
	CPUUsageMax float64 `json:"cpu_max_m"`

	// Memory usage (bytes)
	MemUsageAvg int64 `json:"mem_avg_bytes"`
	MemUsageMax int64 `json:"mem_max_bytes"`

	// GPU usage (if available)
	GPUUsageAvg *float64 `json:"gpu_avg,omitempty"`
	GPUUsageMax *float64 `json:"gpu_max,omitempty"`
	GPUMemAvg   *int64   `json:"gpu_mem_avg_bytes,omitempty"`
	GPUMemMax   *int64   `json:"gpu_mem_max_bytes,omitempty"`
}
