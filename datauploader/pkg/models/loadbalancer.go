package models

// LoadBalancer represents a Kubernetes service of type LoadBalancer
type LoadBalancer struct {
	UID          string            `json:"uid"`
	SKU          string            `json:"sku"`
	Name         string            `json:"name"`
	CreationTime int64             `json:"creation_time"`
	DeletionTime *int64            `json:"deletion_time"`
	Namespace    string            `json:"namespace"`
	Public       bool              `json:"public"`
	Labels       map[string]string `json:"labels"`
}
