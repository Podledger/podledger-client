package watchers

import (
	"log"
	"reflect"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"

	"github.com/podledger/podledger/pkg/models"
	"github.com/podledger/podledger/pkg/storage"
)

// LBWatcher watches Kubernetes LoadBalancer services and updates storage
type LBWatcher struct {
	clientset *kubernetes.Clientset
	storage   *storage.LocalStorage
	stopCh    chan struct{}
}

// NewLBWatcher creates a new LoadBalancer watcher
func NewLBWatcher(clientset *kubernetes.Clientset, storage *storage.LocalStorage) *LBWatcher {
	return &LBWatcher{
		clientset: clientset,
		storage:   storage,
		stopCh:    make(chan struct{}),
	}
}

// Start begins watching services
func (lbw *LBWatcher) Start() {
	watchlist := cache.NewListWatchFromClient(
		lbw.clientset.CoreV1().RESTClient(),
		"services",
		corev1.NamespaceAll,
		fields.Everything(),
	)

	_, controller := cache.NewInformer(
		watchlist,
		&corev1.Service{},
		time.Second*0,
		cache.ResourceEventHandlerFuncs{
			AddFunc:    lbw.onAdd,
			UpdateFunc: lbw.onUpdate,
			DeleteFunc: lbw.onDelete,
		},
	)

	log.Println("Starting LoadBalancer watcher...")
	controller.Run(lbw.stopCh)
}

// Stop stops the watcher
func (lbw *LBWatcher) Stop() {
	close(lbw.stopCh)
}

func (lbw *LBWatcher) onAdd(obj interface{}) {
	svc := obj.(*corev1.Service)
	if svc.Spec.Type == corev1.ServiceTypeLoadBalancer {
		model := lbw.buildLBModel(svc, false)
		lbw.storage.UpsertLB(model)
		log.Printf("LoadBalancer added: %s/%s", model.Namespace, model.Name)
	}
}

func (lbw *LBWatcher) onUpdate(oldObj, newObj interface{}) {
	oldSvc := oldObj.(*corev1.Service)
	newSvc := newObj.(*corev1.Service)

	if newSvc.Spec.Type == corev1.ServiceTypeLoadBalancer {
		oldModel := lbw.buildLBModel(oldSvc, false)
		newModel := lbw.buildLBModel(newSvc, false)

		// Optimization: Only update if the cost model has acutally changed
		if !reflect.DeepEqual(oldModel, newModel) {
			lbw.storage.UpsertLB(newModel)
			log.Printf("LoadBalancer updated: %s/%s", newModel.Namespace, newModel.Name)
		}
	}
}

func (lbw *LBWatcher) onDelete(obj interface{}) {
	svc := obj.(*corev1.Service)
	if svc.Spec.Type == corev1.ServiceTypeLoadBalancer {
		model := lbw.buildLBModel(svc, true)
		lbw.storage.UpsertLB(model)
		log.Printf("LoadBalancer deleted: %s/%s", model.Namespace, model.Name)
	}
}

func (lbw *LBWatcher) buildLBModel(svc *corev1.Service, deleted bool) *models.LoadBalancer {
	lbModel := &models.LoadBalancer{
		UID:          string(svc.UID),
		Name:         svc.Name,
		CreationTime: svc.CreationTimestamp.Unix(),
		Namespace:    svc.Namespace,
		SKU:          "Standard", // Default
		Public:       true,       // Default for LoadBalancer type
		Labels:       svc.Labels,
	}

	// Set deletion time if deleted
	if deleted || !svc.DeletionTimestamp.IsZero() {
		deletionTime := time.Now().Unix()
		if !svc.DeletionTimestamp.IsZero() {
			deletionTime = svc.DeletionTimestamp.Unix()
		}
		lbModel.DeletionTime = &deletionTime
	}

	// Determine if internal/private load balancer
	if isInternalLB(svc) {
		lbModel.Public = false
	}

	// Extract SKU from annotations (cloud provider specific)
	if sku, ok := svc.Annotations["service.beta.kubernetes.io/azure-load-balancer-sku"]; ok {
		lbModel.SKU = "Azure_" + sku
	} else if sku, ok := svc.Annotations["service.beta.kubernetes.io/aws-load-balancer-type"]; ok {
		// AWS: nlb, alb, classic
		if strings.Contains(sku, "nlb") {
			lbModel.SKU = "AWS_nlb"
		} else if strings.Contains(sku, "alb") {
			lbModel.SKU = "AWS_alb"
		} else {
			lbModel.SKU = "AWS_" + sku
		}
	} else if lbType, ok := svc.Annotations["cloud.google.com/load-balancer-type"]; ok {
		lbModel.SKU = "GCP_" + lbType
	} else {
		// Default standard if nothing else found
		lbModel.SKU = "Standard"
	}

	return lbModel
}

// isInternalLB checks if the load balancer is internal/private
func isInternalLB(svc *corev1.Service) bool {
	// Azure
	if internal, ok := svc.Annotations["service.beta.kubernetes.io/azure-load-balancer-internal"]; ok && internal == "true" {
		return true
	}

	// AWS
	if scheme, ok := svc.Annotations["service.beta.kubernetes.io/aws-load-balancer-scheme"]; ok && scheme == "internal" {
		return true
	}
	if internal, ok := svc.Annotations["service.beta.kubernetes.io/aws-load-balancer-internal"]; ok && internal == "true" {
		return true
	}

	// GCP
	if lbType, ok := svc.Annotations["cloud.google.com/load-balancer-type"]; ok && lbType == "Internal" {
		return true
	}
	if networking, ok := svc.Annotations["networking.gke.io/load-balancer-type"]; ok && networking == "Internal" {
		return true
	}

	return false
}
