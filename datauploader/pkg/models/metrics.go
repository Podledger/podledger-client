package models

// PodMetrics represents the dynamic resource usage of a pod
type PodMetrics struct {
	UID string `json:"uid"`

	// CPU usage (millicores)
	CPUUsageAvg float64 `json:"cpu_avg_m"`
	CPUUsageMax float64 `json:"cpu_max_m"`

	// Memory usage (bytes)
	MemUsageAvg int64 `json:"mem_avg_bytes"`
	MemUsageMax int64 `json:"mem_max_bytes"`

	// GPU usage (if available)
	GPUUsageAvg *float64 `json:"gpu_avg,omitempty"` // 0-100% or similar
	GPUUsageMax *float64 `json:"gpu_max,omitempty"`
	GPUMemAvg   *int64   `json:"gpu_mem_avg_bytes,omitempty"`
	GPUMemMax   *int64   `json:"gpu_mem_max_bytes,omitempty"`
}

// NodeMetrics represents the dynamic resource usage of a node
type NodeMetrics struct {
	UID string `json:"uid"`

	CPUUsageAvg float64 `json:"cpu_avg_m"`
	CPUUsageMax float64 `json:"cpu_max_m"`

	MemUsageAvg int64 `json:"mem_avg_bytes"`
	MemUsageMax int64 `json:"mem_max_bytes"`

	// GPU usage (if available)
	GPUUsageAvg *float64 `json:"gpu_avg,omitempty"` // 0-100%
	GPUUsageMax *float64 `json:"gpu_max,omitempty"`
	GPUMemAvg   *int64   `json:"gpu_mem_avg_bytes,omitempty"`
	GPUMemMax   *int64   `json:"gpu_mem_max_bytes,omitempty"`
}
