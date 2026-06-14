package models

// Node represents a Kubernetes node with cost-relevant metadata
type Node struct {
	UID                  string            `json:"uid"`
	Name                 string            `json:"name"`
	CreationTime         int64             `json:"creation_time"`
	DeletionTime         *int64            `json:"deletion_time"`
	ProviderID           string            `json:"provider_id"`
	InstanceType         string            `json:"instance_type"`
	NodeFamily           string            `json:"node_family"`
	Zone                 string            `json:"zone"`
	Region               string            `json:"region"`
	OS                   string            `json:"os"`
	OSImage              string            `json:"os_image"`
	KernelVersion        string            `json:"kernel_version"`
	CPUCapacity          int64             `json:"cpu_capacity"`           // in millicores
	MemoryCapacity       int64             `json:"memory_capacity"`        // in KB
	CPUAllocatable       int64             `json:"cpu_allocatable"`        // in millicores
	MemoryAllocatable    int64             `json:"memory_allocatable"`     // in KB
	GPUCapacity          int64             `json:"gpu_capacity"`           // count
	GPUAllocatable       int64             `json:"gpu_allocatable"`        // count
	GPUType              string            `json:"gpu_type"`               // For GCP: nvidia-t4, nvidia-v100, etc.
	GPUMemoryCapacity    int64             `json:"gpu_memory_capacity"`    // in MB
	GPUMemoryAllocatable int64             `json:"gpu_memory_allocatable"` // in MB
	Spot                 bool              `json:"spot"`
	DiskType             string            `json:"disk_type"`
	StorageSize          int64             `json:"storage_size"` // in KB
	Labels               map[string]string `json:"labels"`
}
