package watchers

import (
	"context"
	"fmt"
	"log"
	"reflect"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"

	"github.com/podledger/podledger/pkg/models"
	"github.com/podledger/podledger/pkg/storage"
)

// PodWatcher watches Kubernetes pods and updates storage
type PodWatcher struct {
	clientset *kubernetes.Clientset
	storage   *storage.LocalStorage
	stopCh    chan struct{}
}

// NewPodWatcher creates a new pod watcher
func NewPodWatcher(clientset *kubernetes.Clientset, storage *storage.LocalStorage) *PodWatcher {
	return &PodWatcher{
		clientset: clientset,
		storage:   storage,
		stopCh:    make(chan struct{}),
	}
}

// Start begins watching pods
func (pw *PodWatcher) Start() {
	watchlist := cache.NewListWatchFromClient(
		pw.clientset.CoreV1().RESTClient(),
		"pods",
		corev1.NamespaceAll,
		fields.Everything(),
	)

	_, controller := cache.NewInformer(
		watchlist,
		&corev1.Pod{},
		time.Second*0,
		cache.ResourceEventHandlerFuncs{
			AddFunc:    pw.onAdd,
			UpdateFunc: pw.onUpdate,
			DeleteFunc: pw.onDelete,
		},
	)

	log.Println("Starting Pod watcher...")
	controller.Run(pw.stopCh)
}

// Stop stops the watcher
func (pw *PodWatcher) Stop() {
	close(pw.stopCh)
}

func (pw *PodWatcher) onAdd(obj interface{}) {
	pod := obj.(*corev1.Pod)
	model := pw.buildPodModel(pod, false)
	pw.storage.UpsertPod(model)
	log.Printf("Pod added: %s/%s", model.Namespace, model.Name)
}

func (pw *PodWatcher) onUpdate(oldObj, newObj interface{}) {
	oldPod := oldObj.(*corev1.Pod)
	newPod := newObj.(*corev1.Pod)

	oldModel := pw.buildPodModel(oldPod, false)
	newModel := pw.buildPodModel(newPod, false)

	// Optimization: Only update if the cost model has actually changed
	if !reflect.DeepEqual(oldModel, newModel) {
		pw.storage.UpsertPod(newModel)
		log.Printf("Pod updated: %s/%s", newModel.Namespace, newModel.Name)
	}
}

func (pw *PodWatcher) onDelete(obj interface{}) {
	pod := obj.(*corev1.Pod)
	model := pw.buildPodModel(pod, true)
	pw.storage.UpsertPod(model)
	log.Printf("Pod deleted: %s/%s", model.Namespace, model.Name)
}

func (pw *PodWatcher) buildPodModel(pod *corev1.Pod, deleted bool) *models.Pod {
	podModel := &models.Pod{
		UID:          string(pod.UID),
		Name:         pod.Name,
		CreationTime: pod.CreationTimestamp.Unix(),
		Namespace:    pod.Namespace,
		NodeName:     pod.Spec.NodeName,
		Labels:       pod.Labels,
		VolumeNames:  []string{},
	}

	// Set deletion time if deleted
	if deleted || !pod.DeletionTimestamp.IsZero() {
		deletionTime := time.Now().Unix()
		if !pod.DeletionTimestamp.IsZero() {
			deletionTime = pod.DeletionTimestamp.Unix()
		}
		podModel.DeletionTime = &deletionTime
	}

	// Calculate total CPU and memory requests
	var totalCPU, totalMemory int64
	for _, container := range pod.Spec.Containers {
		if cpu := container.Resources.Requests[corev1.ResourceCPU]; !cpu.IsZero() {
			totalCPU += cpu.MilliValue()
		}
		if memory := container.Resources.Requests[corev1.ResourceMemory]; !memory.IsZero() {
			totalMemory += memory.Value() / 1024 // Convert to KB
		}
	}
	podModel.CPURequest = totalCPU
	podModel.MemoryRequest = totalMemory

	// Extract volume names (PVC names)
	for _, volume := range pod.Spec.Volumes {
		if volume.PersistentVolumeClaim != nil {
			podModel.VolumeNames = append(podModel.VolumeNames, volume.PersistentVolumeClaim.ClaimName)
		}
	}

	// Extract owner reference (resolve to top-level controller)
	podModel.Owner = pw.getTopLevelOwner(pod)

	// Extract GPU information if present
	gpuRequested, gpuMemory, migProfile := extractGPUInfo(pod)
	if gpuRequested > 0 {
		podModel.GPURequested = &gpuRequested
		if gpuMemory > 0 {
			podModel.GPUMemoryRequestedMB = &gpuMemory
		}
		if migProfile != "" {
			podModel.GPUMIGProfile = &migProfile
		}
	}

	return podModel
}

// getTopLevelOwner resolves the top-level controller (e.g., Deployment from ReplicaSet)
// with label-based fallback if API resolution fails
func (pw *PodWatcher) getTopLevelOwner(pod *corev1.Pod) string {
	if len(pod.OwnerReferences) == 0 {
		// No owner reference, try label fallback
		return pw.getOwnerFromLabels(pod)
	}

	owner := pod.OwnerReferences[0]
	kind := owner.Kind
	name := owner.Name

	// If owned by ReplicaSet, try to resolve to Deployment
	if kind == "ReplicaSet" {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		rs, err := pw.clientset.AppsV1().ReplicaSets(pod.Namespace).Get(ctx, name, metav1.GetOptions{})
		if err == nil && len(rs.OwnerReferences) > 0 {
			rsOwner := rs.OwnerReferences[0]
			return rsOwner.Kind + "/" + rsOwner.Name
		}

		// ReplicaSet lookup failed, try label fallback
		if err != nil {
			log.Printf("Failed to resolve ReplicaSet %s/%s: %v, using label fallback", pod.Namespace, name, err)
			if labelOwner := pw.getOwnerFromLabels(pod); labelOwner != "" {
				return labelOwner
			}
		}
	}

	// If owned by Job, try to resolve to CronJob
	if kind == "Job" {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		job, err := pw.clientset.BatchV1().Jobs(pod.Namespace).Get(ctx, name, metav1.GetOptions{})
		if err == nil && len(job.OwnerReferences) > 0 {
			jobOwner := job.OwnerReferences[0]
			return jobOwner.Kind + "/" + jobOwner.Name
		}

		// Job lookup failed, try label fallback
		if err != nil {
			log.Printf("Failed to resolve Job %s/%s: %v, using label fallback", pod.Namespace, name, err)
			if labelOwner := pw.getOwnerFromLabels(pod); labelOwner != "" {
				return labelOwner
			}
		}
	}

	// Return the immediate owner for other cases (DaemonSet, StatefulSet, etc.)
	return kind + "/" + name
}

// getOwnerFromLabels attempts to extract owner information from standard Kubernetes labels
func (pw *PodWatcher) getOwnerFromLabels(pod *corev1.Pod) string {
	// Try app.kubernetes.io/name label (recommended)
	if appName, ok := pod.Labels["app.kubernetes.io/name"]; ok && appName != "" {
		return "App/" + appName
	}

	// Fallback to app label (common)
	if appName, ok := pod.Labels["app"]; ok && appName != "" {
		return "App/" + appName
	}

	// No suitable label found
	return ""
}

// extractGPUInfo extracts GPU-related information from pod
func extractGPUInfo(pod *corev1.Pod) (gpuCount int, gpuMemoryMB int, migProfile string) {
	for _, container := range pod.Spec.Containers {
		// Check for NVIDIA GPU requests
		if gpu := container.Resources.Requests["nvidia.com/gpu"]; !gpu.IsZero() {
			gpuCount += int(gpu.Value())
		}

		// Check for AMD GPU requests
		if gpu := container.Resources.Requests["amd.com/gpu"]; !gpu.IsZero() {
			gpuCount += int(gpu.Value())
		}

		// Check for MIG profile
		if mig := container.Resources.Requests["nvidia.com/mig-1g.5gb"]; !mig.IsZero() {
			gpuCount += int(mig.Value())
			migProfile = "1g.5gb"
			gpuMemoryMB = 5120
		} else if mig := container.Resources.Requests["nvidia.com/mig-1g.10gb"]; !mig.IsZero() {
			gpuCount += int(mig.Value())
			migProfile = "1g.10gb"
			gpuMemoryMB = 10240
		} else if mig := container.Resources.Requests["nvidia.com/mig-1g.20gb"]; !mig.IsZero() {
			gpuCount += int(mig.Value())
			migProfile = "1g.20gb"
			gpuMemoryMB = 20480
		} else if mig := container.Resources.Requests["nvidia.com/mig-2g.10gb"]; !mig.IsZero() {
			gpuCount += int(mig.Value())
			migProfile = "2g.10gb"
			gpuMemoryMB = 10240
		} else if mig := container.Resources.Requests["nvidia.com/mig-3g.20gb"]; !mig.IsZero() {
			gpuCount += int(mig.Value())
			migProfile = "3g.20gb"
			gpuMemoryMB = 20480
		} else if mig := container.Resources.Requests["nvidia.com/mig-4g.20gb"]; !mig.IsZero() {
			gpuCount += int(mig.Value())
			migProfile = "4g.20gb"
			gpuMemoryMB = 20480
		} else if mig := container.Resources.Requests["nvidia.com/mig-7g.40gb"]; !mig.IsZero() {
			gpuCount += int(mig.Value())
			migProfile = "7g.40gb"
			gpuMemoryMB = 40960
		}
	}

	// If GPU requested but no MIG profile, try to infer memory from annotations
	if gpuCount > 0 && gpuMemoryMB == 0 {
		if memStr, ok := pod.Annotations["gpu-memory-mb"]; ok {
			// Parse memory from annotation if present
			var mem int
			if _, err := fmt.Sscanf(memStr, "%d", &mem); err == nil {
				gpuMemoryMB = mem
			}
		}
	}

	return
}
