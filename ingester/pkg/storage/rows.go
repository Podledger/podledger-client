package storage

import (
	"time"
)

// NodeMetricRow maps to 'nodes_metrics' hypertable
type NodeMetricRow struct {
	Timestamp      time.Time
	ClusterID      string
	UID            string
	Name           string
	InstanceType   string
	NodeFamily     string
	Zone           string
	OS             string
	OSImage        string
	KernelVersion  string
	CapacityCPU    float64
	CapacityRAM    float64
	CapacityGPU    float64
	GPUType        string
	BootDiskType   string
	BootDiskSizeGB float64
	Lifecycle      string
	// Usage moved to NodeUsageRow

	Cost          float64
	BootDiskCost  float64
	GPUCost       float64
	IndexedLabels []byte // JSONB
	Labels        []byte // JSONB
}

// PodMetricRow maps to 'pods_metrics' hypertable (Cost Only)
type PodMetricRow struct {
	Timestamp time.Time
	ClusterID string
	UID       string
	Name      string
	Namespace string
	NodeUID   string

	// Request (Metadata)
	RequestCPU float64
	RequestRAM float64

	// Usage moved to PodUsageRow

	PVCUIDs       []string // stored as text[] in DB
	Cost          float64
	PVCCost       float64 // Cost of attached PVCs
	IndexedLabels []byte  // JSONB
	Labels        []byte  // JSONB
}

// PVMetricRow maps to 'pvs_metrics' hypertable
type PVMetricRow struct {
	Timestamp      time.Time
	ClusterID      string
	UID            string
	Name           string
	PVCUID         string
	Namespace      string
	Provisioner    string
	DiskType       string
	Region         string
	RedundancyType string
	IOPS           float64
	ThroughputMbps float64
	Status         string
	SizeGB         float64
	Cost           float64
	IndexedLabels  []byte // JSONB
	Labels         []byte // JSONB
}

// LBMetricRow maps to 'lbs_metrics' hypertable
type LBMetricRow struct {
	Timestamp      time.Time
	ClusterID      string
	UID            string
	Name           string
	Namespace      string
	LBType         string
	DataProcessed  float64
	FixedCost      float64
	ProcessingCost float64
	Cost           float64
	IndexedLabels  []byte // JSONB
	Labels         []byte // JSONB
}

// PVCMetadataRow maps to 'pvcs' table
type PVCMetadataRow struct {
	ClusterID    string
	UID          string
	Name         string
	Namespace    string
	VolumeName   string
	CreatedAt    time.Time
	LastSeen     time.Time
	DeletionTime *time.Time
	Labels       []byte // JSONB
}

// PricingRow maps to 'pricing_catalog'
type PricingRow struct {
	Provider  string
	Region    string
	SKUName   string
	SKUType   string // 'compute', 'storage', 'loadbalancer', 'network', 'os-license'
	UnitType  string // 'hour', 'gb', 'gb-month', 'request' - default 'hour'
	Lifecycle string
	OS        string
	UnitPrice float64 // Price per unit (hour, GB, etc.)
	Currency  string
}

// NodeUsageRow maps to 'nodes_usage' hypertable
type NodeUsageRow struct {
	Timestamp   time.Time
	ClusterID   string
	UID         string
	UsageCPUAvg float64
	UsageCPUMax float64
	UsageRAMAvg float64
	UsageRAMMax float64

	// GPU usage (nil = not available)
	UsageGPUAvg    *float64 // 0-100% utilization
	UsageGPUMax    *float64
	UsageGPUMemAvg *float64 // GB
	UsageGPUMemMax *float64 // GB

	MatchLabels []byte // JSONB
}

// PodUsageRow maps to 'pods_usage' hypertable
type PodUsageRow struct {
	Timestamp   time.Time
	ClusterID   string
	UID         string
	UsageCPUAvg float64
	UsageCPUMax float64
	UsageRAMAvg float64
	UsageRAMMax float64

	// GPU usage (nil = not available)
	UsageGPUAvg    *float64 // 0-100% utilization
	UsageGPUMax    *float64
	UsageGPUMemAvg *float64 // GB
	UsageGPUMemMax *float64 // GB
}
