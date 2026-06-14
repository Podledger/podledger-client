package watchers

import (
	"fmt"
	"log"
	"reflect"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"

	"github.com/podledger/podledger/pkg/models"
	"github.com/podledger/podledger/pkg/storage"
)

// PVWatcher watches Kubernetes PersistentVolumes and updates storage
type PVWatcher struct {
	clientset *kubernetes.Clientset
	storage   *storage.LocalStorage
	stopCh    chan struct{}
	scStore   cache.Store
}

// NewPVWatcher creates a new PV watcher
func NewPVWatcher(clientset *kubernetes.Clientset, storage *storage.LocalStorage) *PVWatcher {
	return &PVWatcher{
		clientset: clientset,
		storage:   storage,
		stopCh:    make(chan struct{}),
	}
}

// Start begins watching PVs
func (pvw *PVWatcher) Start() {
	// 1. StorageClass Cache (Helper)
	scListWatch := cache.NewListWatchFromClient(
		pvw.clientset.StorageV1().RESTClient(),
		"storageclasses",
		corev1.NamespaceAll,
		fields.Everything(),
	)
	scStore, scController := cache.NewInformer(
		scListWatch,
		&storagev1.StorageClass{},
		time.Minute*60,
		cache.ResourceEventHandlerFuncs{},
	)
	pvw.scStore = scStore
	go scController.Run(pvw.stopCh)

	// 2. PV Watcher (Main)
	watchlist := cache.NewListWatchFromClient(
		pvw.clientset.CoreV1().RESTClient(),
		"persistentvolumes",
		corev1.NamespaceAll,
		fields.Everything(),
	)

	_, controller := cache.NewInformer(
		watchlist,
		&corev1.PersistentVolume{},
		time.Second*0,
		cache.ResourceEventHandlerFuncs{
			AddFunc:    pvw.onAdd,
			UpdateFunc: pvw.onUpdate,
			DeleteFunc: pvw.onDelete,
		},
	)

	log.Println("Starting PV watcher...")
	controller.Run(pvw.stopCh)
}

// Stop stops the watcher
func (pvw *PVWatcher) Stop() {
	close(pvw.stopCh)
}

func (pvw *PVWatcher) onAdd(obj interface{}) {
	pv := obj.(*corev1.PersistentVolume)
	model := pvw.buildPVModel(pv, false)
	pvw.storage.UpsertPV(model)
	log.Printf("PV added: %s", model.Name)
}

func (pvw *PVWatcher) onUpdate(oldObj, newObj interface{}) {
	oldPV := oldObj.(*corev1.PersistentVolume)
	newPV := newObj.(*corev1.PersistentVolume)

	oldModel := pvw.buildPVModel(oldPV, false)
	newModel := pvw.buildPVModel(newPV, false)

	// Optimization: Only update if the cost model has acutally changed
	if !reflect.DeepEqual(oldModel, newModel) {
		pvw.storage.UpsertPV(newModel)
		log.Printf("PV updated: %s", newModel.Name)
	}
}

func (pvw *PVWatcher) onDelete(obj interface{}) {
	pv := obj.(*corev1.PersistentVolume)
	model := pvw.buildPVModel(pv, true)
	pvw.storage.UpsertPV(model)
	log.Printf("PV deleted: %s", model.Name)
}

func (pvw *PVWatcher) buildPVModel(pv *corev1.PersistentVolume, deleted bool) *models.PersistentVolume {
	pvModel := &models.PersistentVolume{
		UID:          string(pv.UID),
		Name:         pv.Name,
		CreationTime: pv.CreationTimestamp.Unix(),
		Status:       string(pv.Status.Phase),
		Labels:       pv.Labels,
	}

	// Set deletion time if deleted
	if deleted || !pv.DeletionTimestamp.IsZero() {
		deletionTime := time.Now().Unix()
		if !pv.DeletionTimestamp.IsZero() {
			deletionTime = pv.DeletionTimestamp.Unix()
		}
		pvModel.DeletionTime = &deletionTime
	}

	// Extract capacity
	if capacity := pv.Spec.Capacity[corev1.ResourceStorage]; !capacity.IsZero() {
		pvModel.Capacity = capacity.Value() / 1024 // Convert to KB
	}

	// Extract claim reference
	if pv.Spec.ClaimRef != nil {
		pvModel.ClaimPVCUID = string(pv.Spec.ClaimRef.UID)
		pvModel.ClaimNamespace = pv.Spec.ClaimRef.Namespace
	}

	// Extract provisioner from CSI or other sources
	if pv.Spec.CSI != nil {
		pvModel.Provisioner = pv.Spec.CSI.Driver

		// Extract disk type and other parameters from CSI
		if diskType, ok := pv.Spec.CSI.VolumeAttributes["skuName"]; ok {
			pvModel.DiskType = diskType
		} else if diskType, ok := pv.Spec.CSI.VolumeAttributes["type"]; ok {
			pvModel.DiskType = diskType
		} else if diskType, ok := pv.Spec.CSI.VolumeAttributes["storageAccountType"]; ok {
			pvModel.DiskType = diskType
		}

		// Extract IOPS if available
		if iopsStr, ok := pv.Spec.CSI.VolumeAttributes["iops"]; ok {
			var iops int
			fmt.Sscanf(iopsStr, "%d", &iops)
			pvModel.IOPS = iops
		}

		// Extract throughput if available
		if throughputStr, ok := pv.Spec.CSI.VolumeAttributes["throughput"]; ok {
			var throughput int
			fmt.Sscanf(throughputStr, "%d", &throughput)
			pvModel.ThroughputMbps = throughput
		}
	} else if pv.Spec.AWSElasticBlockStore != nil {
		pvModel.Provisioner = "kubernetes.io/aws-ebs"
	} else if pv.Spec.AzureDisk != nil {
		pvModel.Provisioner = "kubernetes.io/azure-disk"
		if pv.Spec.AzureDisk.Kind != nil {
			pvModel.DiskType = string(*pv.Spec.AzureDisk.Kind)
		}
	} else if pv.Spec.GCEPersistentDisk != nil {
		pvModel.Provisioner = "kubernetes.io/gce-pd"
		// PDType field doesn't exist in the API, will be inferred from storage class
	}

	// Try to fetch specific disk type from StorageClass parameters (using local cache)
	if pvModel.DiskType == "" && pv.Spec.StorageClassName != "" {
		item, exists, err := pvw.scStore.GetByKey(pv.Spec.StorageClassName)
		if exists && err == nil {
			sc := item.(*storagev1.StorageClass)
			// Check common parameter keys
			// GCP: type (pd-standard, pd-ssd)
			if t, ok := sc.Parameters["type"]; ok {
				pvModel.DiskType = t
			}
			// Azure: skuName, storageAccountType
			if t, ok := sc.Parameters["skuName"]; ok {
				pvModel.DiskType = t
			}
			if t, ok := sc.Parameters["storageAccountType"]; ok {
				pvModel.DiskType = t
			}
			// AWS: type, volumeType
			if t, ok := sc.Parameters["volumeType"]; ok {
				pvModel.DiskType = t
			}
			if t, ok := sc.Parameters["type"]; ok {
				pvModel.DiskType = t
			}
		}
	}

	// Infer disk type from storage class name if not set (Fallback)
	if pvModel.DiskType == "" {
		pvModel.DiskType = inferDiskType(pv, pvModel.Provisioner)
	}

	// Set default IOPS and throughput based on disk type and size if not set
	if pvModel.IOPS == 0 || pvModel.ThroughputMbps == 0 {
		iops, throughput := inferPerformance(pvModel.DiskType, pvModel.Capacity)
		if pvModel.IOPS == 0 {
			pvModel.IOPS = iops
		}
		if pvModel.ThroughputMbps == 0 {
			pvModel.ThroughputMbps = throughput
		}
	}

	// Extract redundancy type
	pvModel.RedundancyType = extractRedundancyType(pv)

	// Extract region from labels
	if region, ok := pv.Labels["topology.kubernetes.io/region"]; ok {
		pvModel.Region = region
	} else if region, ok := pv.Labels["failure-domain.beta.kubernetes.io/region"]; ok {
		pvModel.Region = region
	}

	// Fallback: Infer region from Zone label if Region not found
	if pvModel.Region == "" {
		var zone string
		// Check labels first
		if z, ok := pv.Labels["topology.kubernetes.io/zone"]; ok {
			zone = z
		} else if z, ok := pv.Labels["failure-domain.beta.kubernetes.io/zone"]; ok {
			zone = z
		} else if z, ok := pv.Labels["topology.gke.io/zone"]; ok {
			zone = z
		}

		// Check NodeAffinity if label missing
		if zone == "" && pv.Spec.NodeAffinity != nil && pv.Spec.NodeAffinity.Required != nil {
			for _, term := range pv.Spec.NodeAffinity.Required.NodeSelectorTerms {
				for _, expr := range term.MatchExpressions {
					if expr.Key == "topology.kubernetes.io/zone" ||
						expr.Key == "failure-domain.beta.kubernetes.io/zone" ||
						expr.Key == "topology.gke.io/zone" {
						if len(expr.Values) > 0 {
							zone = expr.Values[0]
							break
						}
					}
				}
				if zone != "" {
					break
				}
			}
		}

		if zone != "" {
			// Convert zone to region by stripping the trailing AZ letter(s).
			// AWS format:  us-east-1c   → us-east-1   (AZ = single letter suffix)
			// GCP format:  us-central1-a → us-central1 (AZ = -<letter> suffix)
			// Strip any trailing lowercase letters, then any trailing hyphen.
			trimmed := strings.TrimRight(zone, "abcdefghijklmnopqrstuvwxyz")
			trimmed = strings.TrimRight(trimmed, "-")
			if trimmed != "" {
				pvModel.Region = trimmed
			} else {
				pvModel.Region = zone // Fallback if format unknown
			}
		}
	}

	// Extract access tier
	if pv.Spec.CSI != nil {
		if accessTier, ok := pv.Spec.CSI.VolumeAttributes["accessTier"]; ok {
			pvModel.AccessTier = accessTier
		}
	}
	// Fallback to labels
	if pvModel.AccessTier == "" {
		if accessTier, ok := pv.Labels["accessTier"]; ok {
			pvModel.AccessTier = accessTier
		}
	}

	return pvModel
}

// Helper functions

func inferDiskType(pv *corev1.PersistentVolume, provisioner string) string {
	// 1. Check Provisioner for Cloud-Specific Defaults
	if strings.Contains(provisioner, "gce") || strings.Contains(provisioner, "gcp") || strings.Contains(provisioner, "csi.storage.gke.io") {
		scName := strings.ToLower(pv.Spec.StorageClassName)
		if strings.Contains(scName, "ssd") {
			return "pd-ssd"
		} else if strings.Contains(scName, "balanced") {
			return "pd-balanced"
		}
		// Default GCE Standard
		return "pd-standard"
	}

	// AWS Provisioner check
	if strings.Contains(provisioner, "aws") || strings.Contains(provisioner, "ebs") {
		scName := strings.ToLower(pv.Spec.StorageClassName)
		if strings.Contains(scName, "gp3") {
			return "gp3"
		}
		if strings.Contains(scName, "io1") || strings.Contains(scName, "io2") {
			return "io2"
		}
		return "gp2"
	}

	// Try to infer from storage class name (Generic fallback or Azure specific)
	if pv.Spec.StorageClassName != "" {
		scName := strings.ToLower(pv.Spec.StorageClassName)

		// Azure patterns (Explicit Azure names)
		if strings.Contains(scName, "premium") {
			return "Premium_LRS"
		} else if strings.Contains(scName, "standard-ssd") || strings.Contains(scName, "standardssd") {
			return "StandardSSD_LRS"
		}

		// Generic "standard" - only map to Standard_LRS if we suspect Azure or default
		// But since we handled GCP/AWS above, this might be Azure or Generic.
		// If provisioner is unknown, "standard" usually implies default cloud disk.
		// For Azure, it is Standard_LRS.
		if strings.Contains(scName, "standard") {
			if strings.Contains(provisioner, "azure") {
				return "Standard_LRS"
			}
			// If strictly "standard" and not GCP/AWS...
			// Maybe return "standard" generic type?
			// But legacy expected Standard_LRS.
			// Let's check provisioner one last time.
			return "Standard_LRS"
		}
	}

	// Default based on provisioner (Final Fallback)
	if strings.Contains(provisioner, "azure") {
		return "Premium_LRS"
	}

	return "standard"
}

func inferPerformance(diskType string, capacityKB int64) (iops int, throughputMbps int) {
	capacityGB := capacityKB / (1024 * 1024)

	// Azure
	if strings.Contains(diskType, "Premium") {
		// Premium SSD has tiered performance
		if capacityGB <= 4 {
			return 120, 25
		} else if capacityGB <= 8 {
			return 120, 25
		} else if capacityGB <= 16 {
			return 120, 25
		} else if capacityGB <= 32 {
			return 120, 25
		} else if capacityGB <= 64 {
			return 240, 50
		} else if capacityGB <= 128 {
			return 500, 100
		} else if capacityGB <= 256 {
			return 1100, 125
		} else if capacityGB <= 512 {
			return 2300, 150
		}
		return 5000, 200
	} else if strings.Contains(diskType, "StandardSSD") {
		return 500, 60
	}

	// AWS gp3
	if diskType == "gp3" {
		return 3000, 125 // Base performance
	} else if diskType == "gp2" {
		iops := int(capacityGB * 3)
		if iops < 100 {
			iops = 100
		}
		if iops > 16000 {
			iops = 16000
		}
		return iops, 250
	}

	// GCP
	if strings.Contains(diskType, "pd-ssd") {
		return int(capacityGB * 30), int(float64(capacityGB) * 0.48)
	} else if strings.Contains(diskType, "pd-balanced") {
		return int(capacityGB * 6), int(float64(capacityGB) * 0.28)
	}

	// Default
	return 500, 100
}

func extractRedundancyType(pv *corev1.PersistentVolume) string {
	// Check labels and annotations
	if redundancy, ok := pv.Labels["redundancy"]; ok {
		return redundancy
	}
	if redundancy, ok := pv.Annotations["redundancy"]; ok {
		return redundancy
	}

	// Check topology for zone information
	if pv.Spec.NodeAffinity != nil && pv.Spec.NodeAffinity.Required != nil {
		for _, term := range pv.Spec.NodeAffinity.Required.NodeSelectorTerms {
			for _, expr := range term.MatchExpressions {
				if expr.Key == "topology.kubernetes.io/zone" && len(expr.Values) == 1 {
					return "zonal"
				} else if expr.Key == "topology.kubernetes.io/zone" && len(expr.Values) > 1 {
					return "regional"
				}
			}
		}
	}

	// Default to zonal
	return "zonal"
}
