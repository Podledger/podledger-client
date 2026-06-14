package models

// PersistentVolumeClaim represents a Kubernetes PVC
type PersistentVolumeClaim struct {
	UID          string            `json:"uid"`
	Name         string            `json:"name"`
	CreationTime int64             `json:"creation_time"`
	DeletionTime *int64            `json:"deletion_time"`
	Namespace    string            `json:"namespace"`
	Labels       map[string]string `json:"labels"`
	Status       string            `json:"status"`
}
