package reconciler

import (
	"context"
	"fmt"
	"log"
	"regexp"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/podledger/podledger/pkg/models"
	"github.com/podledger/podledger/pkg/storage"
)

// Reconciler reconciles all cluster resources on startup
type Reconciler struct {
	clientset *kubernetes.Clientset
	storage   *storage.LocalStorage
}

// NewReconciler creates a new reconciler
func NewReconciler(clientset *kubernetes.Clientset, storage *storage.LocalStorage) *Reconciler {
	return &Reconciler{
		clientset: clientset,
		storage:   storage,
	}
}

// Reconcile fetches all current resources and populates storage
func (r *Reconciler) Reconcile(ctx context.Context) error {
	log.Println("Starting reconciliation of all cluster resources...")

	// Reconcile nodes
	if err := r.reconcileNodes(ctx); err != nil {
		return fmt.Errorf("failed to reconcile nodes: %w", err)
	}

	// Reconcile pods
	if err := r.reconcilePods(ctx); err != nil {
		return fmt.Errorf("failed to reconcile pods: %w", err)
	}

	// Reconcile PVs
	if err := r.reconcilePVs(ctx); err != nil {
		return fmt.Errorf("failed to reconcile PVs: %w", err)
	}

	// Reconcile PVCs
	if err := r.reconcilePVCs(ctx); err != nil {
		return fmt.Errorf("failed to reconcile PVCs: %w", err)
	}

	// Reconcile LoadBalancers
	if err := r.reconcileLBs(ctx); err != nil {
		return fmt.Errorf("failed to reconcile LoadBalancers: %w", err)
	}

	log.Println("Reconciliation completed successfully")
	return nil
}

// ReconcileWithDeletionDetection performs reconciliation and marks missing resources as deleted
func (r *Reconciler) ReconcileWithDeletionDetection(ctx context.Context) error {
	log.Println("Starting reconciliation with deletion detection...")

	// First, run normal reconciliation to update existing resources
	if err := r.Reconcile(ctx); err != nil {
		return err
	}

	// Then, detect and mark deletions
	if err := r.detectDeletions(ctx); err != nil {
		log.Printf("Warning: Deletion detection failed: %v", err)
		// Don't fail reconciliation if deletion detection fails
	}

	return nil
}

// detectDeletions compares storage with cluster and marks missing resources as deleted
func (r *Reconciler) detectDeletions(ctx context.Context) error {
	log.Println("Detecting deleted resources...")

	// Detect deleted nodes
	if err := r.detectDeletedNodes(ctx); err != nil {
		return fmt.Errorf("failed to detect deleted nodes: %w", err)
	}

	// Detect deleted pods
	if err := r.detectDeletedPods(ctx); err != nil {
		return fmt.Errorf("failed to detect deleted pods: %w", err)
	}

	// Detect deleted PVs
	if err := r.detectDeletedPVs(ctx); err != nil {
		return fmt.Errorf("failed to detect deleted PVs: %w", err)
	}

	// Detect deleted PVCs
	if err := r.detectDeletedPVCs(ctx); err != nil {
		return fmt.Errorf("failed to detect deleted PVCs: %w", err)
	}

	// Detect deleted LBs
	if err := r.detectDeletedLBs(ctx); err != nil {
		return fmt.Errorf("failed to detect deleted LBs: %w", err)
	}

	return nil
}

func (r *Reconciler) reconcileNodes(ctx context.Context) error {
	nodes, err := r.clientset.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}

	log.Printf("Reconciling %d nodes...", len(nodes.Items))

	for _, node := range nodes.Items {
		// Process each node through the watcher logic
		// We can't directly call the private method, so we'll duplicate the logic
		// In a real implementation, you'd refactor to share the logic
		nodeModel := extractNodeModel(&node)
		r.storage.UpsertNode(nodeModel)
	}

	return nil
}

func (r *Reconciler) reconcilePods(ctx context.Context) error {
	pods, err := r.clientset.CoreV1().Pods(corev1.NamespaceAll).List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}

	log.Printf("Reconciling %d pods...", len(pods.Items))

	for _, pod := range pods.Items {
		podModel := extractPodModel(&pod, r.clientset)
		r.storage.UpsertPod(podModel)
	}

	return nil
}

func (r *Reconciler) reconcilePVs(ctx context.Context) error {
	pvs, err := r.clientset.CoreV1().PersistentVolumes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}

	log.Printf("Reconciling %d PVs...", len(pvs.Items))

	for _, pv := range pvs.Items {
		pvModel := extractPVModel(&pv)
		r.storage.UpsertPV(pvModel)
	}

	return nil
}

func (r *Reconciler) reconcilePVCs(ctx context.Context) error {
	pvcs, err := r.clientset.CoreV1().PersistentVolumeClaims(corev1.NamespaceAll).List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}

	log.Printf("Reconciling %d PVCs...", len(pvcs.Items))

	for _, pvc := range pvcs.Items {
		pvcModel := extractPVCModel(&pvc)
		r.storage.UpsertPVC(pvcModel)
	}

	return nil
}

func (r *Reconciler) reconcileLBs(ctx context.Context) error {
	services, err := r.clientset.CoreV1().Services(corev1.NamespaceAll).List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}

	lbCount := 0
	for _, svc := range services.Items {
		if svc.Spec.Type == corev1.ServiceTypeLoadBalancer {
			lbModel := extractLBModel(&svc)
			r.storage.UpsertLB(lbModel)
			lbCount++
		}
	}

	log.Printf("Reconciling %d LoadBalancers...", lbCount)
	return nil
}

// Deletion detection methods - catch resources deleted while Podledger was down

func (r *Reconciler) detectDeletedNodes(ctx context.Context) error {
	clusterNodes, err := r.clientset.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}

	clusterUIDs := make(map[string]bool)
	for _, node := range clusterNodes.Items {
		clusterUIDs[string(node.UID)] = true
	}

	storedNodes := r.storage.GetNodes()
	deletedCount := 0
	now := time.Now().Unix()

	for _, storedNode := range storedNodes {
		if storedNode.DeletionTime != nil {
			continue
		}

		if !clusterUIDs[storedNode.UID] {
			storedNode.DeletionTime = &now
			r.storage.UpsertNode(storedNode)
			deletedCount++
			log.Printf("Marked node as deleted: %s (missed during downtime)", storedNode.Name)
		}
	}

	if deletedCount > 0 {
		log.Printf("Detected %d deleted nodes during reconciliation", deletedCount)
	}

	return nil
}

func (r *Reconciler) detectDeletedPods(ctx context.Context) error {
	clusterPods, err := r.clientset.CoreV1().Pods(corev1.NamespaceAll).List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}

	clusterUIDs := make(map[string]bool)
	for _, pod := range clusterPods.Items {
		clusterUIDs[string(pod.UID)] = true
	}

	storedPods := r.storage.GetPods()
	deletedCount := 0
	now := time.Now().Unix()

	for _, storedPod := range storedPods {
		if storedPod.DeletionTime != nil {
			continue
		}

		if !clusterUIDs[storedPod.UID] {
			storedPod.DeletionTime = &now
			r.storage.UpsertPod(storedPod)
			deletedCount++
			log.Printf("Marked pod as deleted: %s/%s (missed during downtime)",
				storedPod.Namespace, storedPod.Name)
		}
	}

	if deletedCount > 0 {
		log.Printf("Detected %d deleted pods during reconciliation", deletedCount)
	}

	return nil
}

func (r *Reconciler) detectDeletedPVs(ctx context.Context) error {
	clusterPVs, err := r.clientset.CoreV1().PersistentVolumes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}

	clusterUIDs := make(map[string]bool)
	for _, pv := range clusterPVs.Items {
		clusterUIDs[string(pv.UID)] = true
	}

	storedPVs := r.storage.GetPVs()
	deletedCount := 0
	now := time.Now().Unix()

	for _, storedPV := range storedPVs {
		if storedPV.DeletionTime != nil {
			continue
		}

		if !clusterUIDs[storedPV.UID] {
			storedPV.DeletionTime = &now
			r.storage.UpsertPV(storedPV)
			deletedCount++
			log.Printf("Marked PV as deleted: %s (missed during downtime)", storedPV.Name)
		}
	}

	if deletedCount > 0 {
		log.Printf("Detected %d deleted PVs during reconciliation", deletedCount)
	}

	return nil
}

func (r *Reconciler) detectDeletedPVCs(ctx context.Context) error {
	clusterPVCs, err := r.clientset.CoreV1().PersistentVolumeClaims(corev1.NamespaceAll).List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}

	clusterUIDs := make(map[string]bool)
	for _, pvc := range clusterPVCs.Items {
		clusterUIDs[string(pvc.UID)] = true
	}

	storedPVCs := r.storage.GetPVCs()
	deletedCount := 0
	now := time.Now().Unix()

	for _, storedPVC := range storedPVCs {
		if storedPVC.DeletionTime != nil {
			continue
		}

		if !clusterUIDs[storedPVC.UID] {
			storedPVC.DeletionTime = &now
			r.storage.UpsertPVC(storedPVC)
			deletedCount++
			log.Printf("Marked PVC as deleted: %s/%s (missed during downtime)",
				storedPVC.Namespace, storedPVC.Name)
		}
	}

	if deletedCount > 0 {
		log.Printf("Detected %d deleted PVCs during reconciliation", deletedCount)
	}

	return nil
}

func (r *Reconciler) detectDeletedLBs(ctx context.Context) error {
	clusterServices, err := r.clientset.CoreV1().Services(corev1.NamespaceAll).List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}

	clusterUIDs := make(map[string]bool)
	for _, svc := range clusterServices.Items {
		if svc.Spec.Type == corev1.ServiceTypeLoadBalancer {
			clusterUIDs[string(svc.UID)] = true
		}
	}

	storedLBs := r.storage.GetLBs()
	deletedCount := 0
	now := time.Now().Unix()

	for _, storedLB := range storedLBs {
		if storedLB.DeletionTime != nil {
			continue
		}

		if !clusterUIDs[storedLB.UID] {
			storedLB.DeletionTime = &now
			r.storage.UpsertLB(storedLB)
			deletedCount++
			log.Printf("Marked LoadBalancer as deleted: %s/%s (missed during downtime)",
				storedLB.Namespace, storedLB.Name)
		}
	}

	if deletedCount > 0 {
		log.Printf("Detected %d deleted LoadBalancers during reconciliation", deletedCount)
	}

	return nil
}

// Helper functions to extract models (simplified versions of watcher logic)
// In production, these should be refactored to share code with watchers

func extractNodeModel(node *corev1.Node) *models.Node {
	// Full extraction matching node_watcher.go logic
	nodeModel := &models.Node{
		UID:           string(node.UID),
		Name:          node.Name,
		CreationTime:  node.CreationTimestamp.Unix(),
		ProviderID:    node.Spec.ProviderID,
		OS:            extractOS(node),
		OSImage:       node.Status.NodeInfo.OSImage,
		KernelVersion: node.Status.NodeInfo.KernelVersion,
		Labels:        node.Labels,
	}

	if !node.DeletionTimestamp.IsZero() {
		deletionTime := node.DeletionTimestamp.Unix()
		nodeModel.DeletionTime = &deletionTime
	}

	// Extract instance type from labels
	if instanceType, ok := node.Labels["node.kubernetes.io/instance-type"]; ok {
		nodeModel.InstanceType = instanceType
	} else if instanceType, ok := node.Labels["beta.kubernetes.io/instance-type"]; ok {
		nodeModel.InstanceType = instanceType
	}

	// Extract node family from instance type
	nodeModel.NodeFamily = extractNodeFamily(nodeModel.InstanceType)

	// Extract zone and region
	if zone, ok := node.Labels["topology.kubernetes.io/zone"]; ok {
		nodeModel.Zone = zone
	} else if zone, ok := node.Labels["failure-domain.beta.kubernetes.io/zone"]; ok {
		nodeModel.Zone = zone
	}

	if region, ok := node.Labels["topology.kubernetes.io/region"]; ok {
		nodeModel.Region = region
	} else if region, ok := node.Labels["failure-domain.beta.kubernetes.io/region"]; ok {
		nodeModel.Region = region
	}

	// Check if spot instance
	nodeModel.Spot = isSpotInstance(node)

	// Extract capacity and allocatable resources
	if cpu := node.Status.Capacity[corev1.ResourceCPU]; !cpu.IsZero() {
		nodeModel.CPUCapacity = cpu.MilliValue()
	}
	if memory := node.Status.Capacity[corev1.ResourceMemory]; !memory.IsZero() {
		nodeModel.MemoryCapacity = memory.Value() / 1024 // Convert to KB
	}
	if cpu := node.Status.Allocatable[corev1.ResourceCPU]; !cpu.IsZero() {
		nodeModel.CPUAllocatable = cpu.MilliValue()
	}
	if memory := node.Status.Allocatable[corev1.ResourceMemory]; !memory.IsZero() {
		nodeModel.MemoryAllocatable = memory.Value() / 1024 // Convert to KB
	}

	// Extract GPU capacity and allocatable
	gpuCap, gpuMemCap := extractNodeGPUInfo(node.Status.Capacity, node.Labels, nodeModel.InstanceType)
	nodeModel.GPUCapacity = gpuCap
	nodeModel.GPUMemoryCapacity = gpuMemCap

	gpuAlloc, gpuMemAlloc := extractNodeGPUInfo(node.Status.Allocatable, node.Labels, nodeModel.InstanceType)
	nodeModel.GPUAllocatable = gpuAlloc
	nodeModel.GPUMemoryAllocatable = gpuMemAlloc

	// Extract storage information
	if ephemeralStorage := node.Status.Capacity[corev1.ResourceEphemeralStorage]; !ephemeralStorage.IsZero() {
		nodeModel.StorageSize = ephemeralStorage.Value() / 1024 // Convert to KB
	}

	// Extract storage tier from labels (cloud provider specific)
	if storageTier, ok := node.Labels["storageprofile"]; ok {
		nodeModel.DiskType = storageTier
	} else if storageTier, ok := node.Labels["node.kubernetes.io/storage-tier"]; ok {
		nodeModel.DiskType = storageTier
	} else {
		// Infer from instance type or default
		nodeModel.DiskType = inferStorageTier(nodeModel.InstanceType, nodeModel.ProviderID)
	}

	return nodeModel
}

func extractPodModel(pod *corev1.Pod, clientset *kubernetes.Clientset) *models.Pod {
	podModel := &models.Pod{
		UID:          string(pod.UID),
		Name:         pod.Name,
		CreationTime: pod.CreationTimestamp.Unix(),
		Namespace:    pod.Namespace,
		NodeName:     pod.Spec.NodeName,
		Labels:       pod.Labels,
		VolumeNames:  []string{},
	}

	if !pod.DeletionTimestamp.IsZero() {
		deletionTime := pod.DeletionTimestamp.Unix()
		podModel.DeletionTime = &deletionTime
	}

	var totalCPU, totalMemory int64
	for _, container := range pod.Spec.Containers {
		if cpu := container.Resources.Requests[corev1.ResourceCPU]; !cpu.IsZero() {
			totalCPU += cpu.MilliValue()
		}
		if memory := container.Resources.Requests[corev1.ResourceMemory]; !memory.IsZero() {
			totalMemory += memory.Value() / 1024
		}
	}
	podModel.CPURequest = totalCPU
	podModel.MemoryRequest = totalMemory

	for _, volume := range pod.Spec.Volumes {
		if volume.PersistentVolumeClaim != nil {
			podModel.VolumeNames = append(podModel.VolumeNames, volume.PersistentVolumeClaim.ClaimName)
		}
	}

	// Extract owner reference (resolve to top-level controller)
	podModel.Owner = getTopLevelOwner(pod, clientset)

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
func getTopLevelOwner(pod *corev1.Pod, clientset *kubernetes.Clientset) string {
	if len(pod.OwnerReferences) == 0 {
		// No owner reference, try label fallback
		return getOwnerFromLabels(pod)
	}

	owner := pod.OwnerReferences[0]
	kind := owner.Kind
	name := owner.Name

	// If owned by ReplicaSet, try to resolve to Deployment
	if kind == "ReplicaSet" {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		rs, err := clientset.AppsV1().ReplicaSets(pod.Namespace).Get(ctx, name, metav1.GetOptions{})
		if err == nil && len(rs.OwnerReferences) > 0 {
			rsOwner := rs.OwnerReferences[0]
			return rsOwner.Kind + "/" + rsOwner.Name
		}

		// ReplicaSet lookup failed, try label fallback
		if err != nil {
			log.Printf("Failed to resolve ReplicaSet %s/%s: %v, using label fallback", pod.Namespace, name, err)
			if labelOwner := getOwnerFromLabels(pod); labelOwner != "" {
				return labelOwner
			}
		}
	}

	// If owned by Job, try to resolve to CronJob
	if kind == "Job" {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		job, err := clientset.BatchV1().Jobs(pod.Namespace).Get(ctx, name, metav1.GetOptions{})
		if err == nil && len(job.OwnerReferences) > 0 {
			jobOwner := job.OwnerReferences[0]
			return jobOwner.Kind + "/" + jobOwner.Name
		}

		// Job lookup failed, try label fallback
		if err != nil {
			log.Printf("Failed to resolve Job %s/%s: %v, using label fallback", pod.Namespace, name, err)
			if labelOwner := getOwnerFromLabels(pod); labelOwner != "" {
				return labelOwner
			}
		}
	}

	// Return the immediate owner for other cases (DaemonSet, StatefulSet, etc.)
	return kind + "/" + name
}

// getOwnerFromLabels attempts to extract owner information from standard Kubernetes labels
func getOwnerFromLabels(pod *corev1.Pod) string {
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

func extractPVModel(pv *corev1.PersistentVolume) *models.PersistentVolume {
	pvModel := &models.PersistentVolume{
		UID:          string(pv.UID),
		Name:         pv.Name,
		CreationTime: pv.CreationTimestamp.Unix(),
		Status:       string(pv.Status.Phase),
		Labels:       pv.Labels,
	}

	if !pv.DeletionTimestamp.IsZero() {
		deletionTime := pv.DeletionTimestamp.Unix()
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
	}

	// Infer disk type from storage class if not set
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

	// Extract access tier (common in Azure Files / storage accounts)
	if pv.Spec.CSI != nil {
		if accessTier, ok := pv.Spec.CSI.VolumeAttributes["accessTier"]; ok {
			pvModel.AccessTier = accessTier
		}
	}
	// Fallback to labels if not in CSI attributes
	if pvModel.AccessTier == "" {
		if accessTier, ok := pv.Labels["accessTier"]; ok {
			pvModel.AccessTier = accessTier
		}
	}

	return pvModel
}

func extractPVCModel(pvc *corev1.PersistentVolumeClaim) *models.PersistentVolumeClaim {
	pvcModel := &models.PersistentVolumeClaim{
		UID:          string(pvc.UID),
		Name:         pvc.Name,
		CreationTime: pvc.CreationTimestamp.Unix(),
		Namespace:    pvc.Namespace,
		Status:       string(pvc.Status.Phase),
		Labels:       pvc.Labels,
	}

	if !pvc.DeletionTimestamp.IsZero() {
		deletionTime := pvc.DeletionTimestamp.Unix()
		pvcModel.DeletionTime = &deletionTime
	}

	return pvcModel
}

func extractLBModel(svc *corev1.Service) *models.LoadBalancer {
	lbModel := &models.LoadBalancer{
		UID:          string(svc.UID),
		Name:         svc.Name,
		CreationTime: svc.CreationTimestamp.Unix(),
		Namespace:    svc.Namespace,
		SKU:          "Standard", // Default
		Public:       true,       // Default for LoadBalancer type
		Labels:       svc.Labels,
	}

	if !svc.DeletionTimestamp.IsZero() {
		deletionTime := svc.DeletionTimestamp.Unix()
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

// Helper functions for node extraction (shared logic with node_watcher.go)

func extractOS(node *corev1.Node) string {
	if os, ok := node.Labels["kubernetes.io/os"]; ok {
		return strings.Title(os)
	}
	if os, ok := node.Labels["beta.kubernetes.io/os"]; ok {
		return strings.Title(os)
	}
	return "Linux" // Default
}

func extractNodeFamily(instanceType string) string {
	// Extract family from instance type (e.g., "Standard_D4s_v5" -> "Ds")
	// Azure: Standard_D4s_v5 -> Ds
	// AWS: m5.xlarge -> m5
	// GCP: n2-standard-4 -> n2

	if strings.Contains(instanceType, "_") {
		// Azure format
		parts := strings.Split(instanceType, "_")
		if len(parts) >= 2 {
			// Extract letters and 's' if present
			family := parts[1]
			re := regexp.MustCompile(`^([A-Za-z]+s?)`)
			if match := re.FindString(family); match != "" {
				return match
			}
		}
	} else if strings.Contains(instanceType, ".") {
		// AWS format
		parts := strings.Split(instanceType, ".")
		if len(parts) >= 1 {
			return parts[0]
		}
	} else if strings.Contains(instanceType, "-") {
		// GCP format
		parts := strings.Split(instanceType, "-")
		if len(parts) >= 1 {
			return parts[0]
		}
	}

	return instanceType
}

func isSpotInstance(node *corev1.Node) bool {
	// Check various labels that indicate spot/preemptible instances
	labels := node.Labels

	// Azure spot
	if priority, ok := labels["kubernetes.azure.com/scalesetpriority"]; ok && priority == "spot" {
		return true
	}

	// AWS spot
	if lifecycle, ok := labels["node.kubernetes.io/lifecycle"]; ok && lifecycle == "spot" {
		return true
	}
	if capacityType, ok := labels["eks.amazonaws.com/capacityType"]; ok && capacityType == "SPOT" {
		return true
	}
	// Karpenter
	if capacityType, ok := labels["karpenter.sh/capacity-type"]; ok && capacityType == "spot" {
		return true
	}

	// GCP preemptible / spot
	if preemptible, ok := labels["cloud.google.com/gke-preemptible"]; ok && preemptible == "true" {
		return true
	}
	if spot, ok := labels["cloud.google.com/gke-spot"]; ok && spot == "true" {
		return true
	}

	// Check taints
	for _, taint := range node.Spec.Taints {
		if taint.Key == "kubernetes.azure.com/scalesetpriority" && taint.Value == "spot" {
			return true
		}
	}

	return false
}

func inferStorageTier(instanceType, providerID string) string {
	// Infer storage tier based on provider and instance type
	if strings.Contains(providerID, "azure") {
		// Azure instances with 's' typically have premium storage
		if strings.Contains(instanceType, "s_") {
			return "Premium_LRS"
		}
		return "StandardSSD_LRS"
	} else if strings.Contains(providerID, "aws") {
		return "gp3"
	} else if strings.Contains(providerID, "gce") {
		return "pd-standard"
	}

	return "standard"
}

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

		// Check for MIG profiles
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
			var mem int
			if _, err := fmt.Sscanf(memStr, "%d", &mem); err == nil {
				gpuMemoryMB = mem
			}
		}
	}

	return
}

// PV helper functions

func inferDiskType(pv *corev1.PersistentVolume, provisioner string) string {
	// Try to infer from storage class name
	if pv.Spec.StorageClassName != "" {
		scName := strings.ToLower(pv.Spec.StorageClassName)

		// Azure patterns
		if strings.Contains(scName, "premium") {
			return "Premium_LRS"
		} else if strings.Contains(scName, "standard-ssd") || strings.Contains(scName, "standardssd") {
			return "StandardSSD_LRS"
		} else if strings.Contains(scName, "standard") {
			return "Standard_LRS"
		}

		// AWS patterns
		if strings.Contains(scName, "gp3") {
			return "gp3"
		} else if strings.Contains(scName, "gp2") {
			return "gp2"
		} else if strings.Contains(scName, "io1") || strings.Contains(scName, "io2") {
			return "io2"
		}

		// GCP patterns
		if strings.Contains(scName, "ssd") {
			return "pd-ssd"
		} else if strings.Contains(scName, "balanced") {
			return "pd-balanced"
		}
	}

	// Default based on provisioner
	if strings.Contains(provisioner, "azure") {
		return "Premium_LRS"
	} else if strings.Contains(provisioner, "aws") {
		return "gp3"
	} else if strings.Contains(provisioner, "gce") {
		return "pd-standard"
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

// extractNodeGPUInfo extracts GPU capacity/allocatable count and total memory
func extractNodeGPUInfo(resources corev1.ResourceList, labels map[string]string, instanceType string) (gpuCount int64, gpuMemoryMB int64) {
	// 1. Check for standard NVIDIA GPUs
	if val, ok := resources["nvidia.com/gpu"]; ok && !val.IsZero() {
		count := val.Value()
		gpuCount += count

		// Try to find per-GPU memory from NFD labels
		if memStr, ok := labels["nvidia.com/gpu.memory"]; ok {
			var memMB int64
			if _, err := fmt.Sscanf(memStr, "%d", &memMB); err == nil {
				gpuMemoryMB += count * memMB
			}
		}
	}

	// 2. Check for MIG profiles
	// Map of MIG profile name to memory size in MB
	migProfiles := map[string]int64{
		"nvidia.com/mig-1g.5gb":  5120,
		"nvidia.com/mig-1g.10gb": 10240,
		"nvidia.com/mig-2g.10gb": 10240, // 2 compute, 10gb mem
		"nvidia.com/mig-1g.20gb": 20480,
		"nvidia.com/mig-3g.20gb": 20480,
		"nvidia.com/mig-4g.20gb": 20480,
		"nvidia.com/mig-2g.20gb": 20480,
		"nvidia.com/mig-7g.40gb": 40960,
		"nvidia.com/mig-7g.80gb": 81920,
	}

	for profile, sizeMB := range migProfiles {
		if val, ok := resources[corev1.ResourceName(profile)]; ok && !val.IsZero() {
			count := val.Value()
			// Note: For MIG, we consider each slice as a "GPU unit" for capacity tracking
			// If mixed mode (both full GPU and MIG) is used, this might double count,
			// but usually nodes are exclusive.
			gpuCount += count
			gpuMemoryMB += count * sizeMB
		}
	}

	return
}
