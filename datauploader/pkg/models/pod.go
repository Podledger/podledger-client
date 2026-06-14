package models

// Pod represents a Kubernetes pod with resource requests and cost metadata
type Pod struct {
	UID                  string            `json:"uid"`
	Name                 string            `json:"name"`
	CreationTime         int64             `json:"creation_time"`
	DeletionTime         *int64            `json:"deletion_time"`
	CPURequest           int64             `json:"cpu_request"`    // in millicores
	MemoryRequest        int64             `json:"memory_request"` // in KB
	Namespace            string            `json:"namespace"`
	NodeName             string            `json:"node_name"`
	VolumeNames          []string          `json:"volume_names"`
	Owner                string            `json:"owner"`
	Labels               map[string]string `json:"labels"`
	GPURequested         *int              `json:"gpu_requested"`
	GPUMemoryRequestedMB *int              `json:"gpu_memory_requested_mb"`
	GPUMIGProfile        *string           `json:"gpu_mig_profile"`
}
