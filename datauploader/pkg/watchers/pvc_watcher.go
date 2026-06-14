package watchers

import (
	"log"
	"reflect"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"

	"github.com/podledger/podledger/pkg/models"
	"github.com/podledger/podledger/pkg/storage"
)

// PVCWatcher watches Kubernetes PersistentVolumeClaims and updates storage
type PVCWatcher struct {
	clientset *kubernetes.Clientset
	storage   *storage.LocalStorage
	stopCh    chan struct{}
}

// NewPVCWatcher creates a new PVC watcher
func NewPVCWatcher(clientset *kubernetes.Clientset, storage *storage.LocalStorage) *PVCWatcher {
	return &PVCWatcher{
		clientset: clientset,
		storage:   storage,
		stopCh:    make(chan struct{}),
	}
}

// Start begins watching PVCs
func (pvcw *PVCWatcher) Start() {
	watchlist := cache.NewListWatchFromClient(
		pvcw.clientset.CoreV1().RESTClient(),
		"persistentvolumeclaims",
		corev1.NamespaceAll,
		fields.Everything(),
	)

	_, controller := cache.NewInformer(
		watchlist,
		&corev1.PersistentVolumeClaim{},
		time.Second*0,
		cache.ResourceEventHandlerFuncs{
			AddFunc:    pvcw.onAdd,
			UpdateFunc: pvcw.onUpdate,
			DeleteFunc: pvcw.onDelete,
		},
	)

	log.Println("Starting PVC watcher...")
	controller.Run(pvcw.stopCh)
}

// Stop stops the watcher
func (pvcw *PVCWatcher) Stop() {
	close(pvcw.stopCh)
}

func (pvcw *PVCWatcher) onAdd(obj interface{}) {
	pvc := obj.(*corev1.PersistentVolumeClaim)
	model := pvcw.buildPVCModel(pvc, false)
	pvcw.storage.UpsertPVC(model)
	log.Printf("PVC added: %s/%s", model.Namespace, model.Name)
}

func (pvcw *PVCWatcher) onUpdate(oldObj, newObj interface{}) {
	oldPVC := oldObj.(*corev1.PersistentVolumeClaim)
	newPVC := newObj.(*corev1.PersistentVolumeClaim)

	oldModel := pvcw.buildPVCModel(oldPVC, false)
	newModel := pvcw.buildPVCModel(newPVC, false)

	// Optimization: Only update if the cost model has actually changed
	if !reflect.DeepEqual(oldModel, newModel) {
		pvcw.storage.UpsertPVC(newModel)
		log.Printf("PVC updated: %s/%s", newModel.Namespace, newModel.Name)
	}
}

func (pvcw *PVCWatcher) onDelete(obj interface{}) {
	pvc := obj.(*corev1.PersistentVolumeClaim)
	model := pvcw.buildPVCModel(pvc, true)
	pvcw.storage.UpsertPVC(model)
	log.Printf("PVC deleted: %s/%s", model.Namespace, model.Name)
}

func (pvcw *PVCWatcher) buildPVCModel(pvc *corev1.PersistentVolumeClaim, deleted bool) *models.PersistentVolumeClaim {
	pvcModel := &models.PersistentVolumeClaim{
		UID:          string(pvc.UID),
		Name:         pvc.Name,
		CreationTime: pvc.CreationTimestamp.Unix(),
		Namespace:    pvc.Namespace,
		Status:       string(pvc.Status.Phase),
		Labels:       pvc.Labels,
	}

	// Set deletion time if deleted
	if deleted || !pvc.DeletionTimestamp.IsZero() {
		deletionTime := time.Now().Unix()
		if !pvc.DeletionTimestamp.IsZero() {
			deletionTime = pvc.DeletionTimestamp.Unix()
		}
		pvcModel.DeletionTime = &deletionTime
	}

	return pvcModel
}
