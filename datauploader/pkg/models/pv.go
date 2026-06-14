package models

// PersistentVolume represents a Kubernetes PV with cost-relevant metadata
type PersistentVolume struct {
	UID            string            `json:"uid"`
	Name           string            `json:"name"`
	CreationTime   int64             `json:"creation_time"`
	DeletionTime   *int64            `json:"deletion_time"`
	Capacity       int64             `json:"capacity"` // in KB
	Provisioner    string            `json:"provisioner"`
	DiskType       string            `json:"disk_type"`
	IOPS           int               `json:"iops"`
	ThroughputMbps int               `json:"throughput_mbps"`
	ClaimPVCUID    string            `json:"claim_pvc_uid"`
	ClaimNamespace string            `json:"claim_namespace"`
	RedundancyType string            `json:"redundancy_type"` // Note: keeping typo from spec -> Fixed
	AccessTier     string            `json:"access_tier"`
	Region         string            `json:"region"`
	Labels         map[string]string `json:"labels"`
	Status         string            `json:"status"`
}
