package snapshot

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/podledger/podledger-ingester/pkg/storage"
)

// CostSnapshotWorker generates periodic cost snapshots for PVs and LBs
// even when no new costmetadata files arrive
type CostSnapshotWorker struct {
	pool          *pgxpool.Pool
	interval      time.Duration
	indexedLabels []string
}

func NewCostSnapshotWorker(pool *pgxpool.Pool, interval time.Duration) *CostSnapshotWorker {
	// Load indexed labels from environment variable (comma-separated)
	indexedLabelsEnv := os.Getenv("INDEXED_LABELS")
	var indexedLabels []string

	if indexedLabelsEnv != "" {
		// Split by comma and trim whitespace
		for _, label := range strings.Split(indexedLabelsEnv, ",") {
			trimmed := strings.TrimSpace(label)
			if trimmed != "" {
				indexedLabels = append(indexedLabels, trimmed)
			}
		}
	}

	// Fallback to default if not configured
	if len(indexedLabels) == 0 {
		indexedLabels = []string{
			"app",
			"team",
			"project",
			"owner",
			"environment",
			"app.kubernetes.io/name",
			"app.kubernetes.io/component",
			"app.kubernetes.io/instance",
		}
		log.Printf("Using default indexed labels: %v", indexedLabels)
	} else {
		log.Printf("Loaded indexed labels from config: %v", indexedLabels)
	}

	return &CostSnapshotWorker{
		pool:          pool,
		interval:      interval,
		indexedLabels: indexedLabels,
	}
}

// extractIndexedLabels extracts only the configured indexed labels from the full labels JSONB
func (w *CostSnapshotWorker) extractIndexedLabels(labelsJSON []byte) []byte {
	if len(labelsJSON) == 0 {
		return []byte("{}")
	}

	// Parse full labels
	var allLabels map[string]string
	if err := json.Unmarshal(labelsJSON, &allLabels); err != nil {
		log.Printf("Warning: Failed to parse labels JSON: %v", err)
		return []byte("{}")
	}

	// Extract only indexed labels
	indexedLabelsMap := make(map[string]string)
	for _, key := range w.indexedLabels {
		if value, exists := allLabels[key]; exists {
			indexedLabelsMap[key] = value
		}
	}

	// Marshal back to JSON
	result, err := json.Marshal(indexedLabelsMap)
	if err != nil {
		log.Printf("Warning: Failed to marshal indexed labels: %v", err)
		return []byte("{}")
	}

	return result
}

// Start runs the worker that generates hourly cost snapshots
func (w *CostSnapshotWorker) Start(ctx context.Context) {
	// 1. Backfill Validation
	// Find the last recorded snapshot timestamp to determine where to start backfilling.
	lastTimestamp, err := w.getLastSnapshotTime(ctx)
	if err != nil {
		log.Printf("Warning: Failed to get last snapshot time: %v. Starting from now.", err)
		lastTimestamp = time.Now().Truncate(w.interval)
	}

	// If no data exists, start from 24 hours ago (reasonable default for fresh install)
	if lastTimestamp.IsZero() {
		lastTimestamp = time.Now().Add(-24 * time.Hour).Truncate(w.interval)
	}

	// Loop from lastTimestamp + interval up to present
	startTime := lastTimestamp.Add(w.interval)
	endTime := time.Now().Truncate(w.interval)

	if startTime.Before(endTime) || startTime.Equal(endTime) {
		log.Printf("Backfilling cost snapshots from %s to %s...", startTime, endTime)
		for t := startTime; !t.After(endTime); t = t.Add(w.interval) {
			select {
			case <-ctx.Done():
				return
			default:
				log.Printf("Backfilling snapshot for: %s", t)
				w.generateSnapshots(ctx, t)
			}
		}
		log.Println("Backfill complete.")
	} else {
		log.Println("No backfill needed.")
	}

	// 2. Scheduled Execution
	ticker := time.NewTicker(w.interval)
	defer ticker.Stop()

	log.Println("Starting Cost Snapshot Worker (hourly)")

	for {
		select {
		case <-ticker.C:
			// Snapshot for current hour
			w.generateSnapshots(ctx, time.Now().Truncate(w.interval))
		case <-ctx.Done():
			log.Println("Cost Snapshot Worker stopped")
			return
		}
	}
}

// getLastSnapshotTime retrieves the latest timestamp from the largest cost table
func (w *CostSnapshotWorker) getLastSnapshotTime(ctx context.Context) (time.Time, error) {
	var lastTime time.Time
	// We check nodes_metrics as it's the primary cost table
	err := w.pool.QueryRow(ctx, "SELECT MAX(timestamp) FROM nodes_metrics").Scan(&lastTime)
	if err != nil {
		// If table is empty or query fails (e.g. NULL), we return zero time
		return time.Time{}, nil
	}
	return lastTime, nil
}

// generateSnapshots creates cost snapshots for all resources at a specific timestamp
func (w *CostSnapshotWorker) generateSnapshots(ctx context.Context, timestamp time.Time) {

	log.Printf("Generating hourly cost snapshots for timestamp: %s", timestamp)

	if err := w.snapshotNodes(ctx, timestamp); err != nil {
		log.Printf("Error generating Node snapshots: %v", err)
	}

	if err := w.snapshotPods(ctx, timestamp); err != nil {
		log.Printf("Error generating Pod snapshots: %v", err)
	}

	if err := w.snapshotPVs(ctx, timestamp); err != nil {
		log.Printf("Error generating PV snapshots: %v", err)
	}

	if err := w.snapshotLBs(ctx, timestamp); err != nil {
		log.Printf("Error generating LB snapshots: %v", err)
	}
}

// snapshotNodes generates cost snapshots for nodes
func (w *CostSnapshotWorker) snapshotNodes(ctx context.Context, timestamp time.Time) error {
	store := &storage.DB{Pool: w.pool}

	// 1. Fetch Active Nodes
	previousSnapshot := timestamp.Add(-1 * time.Hour)
	query := `
		SELECT n.uid, n.cluster_id, n.name, n.instance_type, n.node_family, n.zone, 
		       n.os, n.os_image, n.kernel_version, n.capacity_cpu_cores, n.capacity_ram_gb, n.capacity_gpu_count, COALESCE(n.gpu_type, ''),
		       n.boot_disk_type, n.boot_disk_size_gb, COALESCE(n.lifecycle, 'on-demand'), n.labels, c.region, c.provider
		FROM nodes n
		JOIN clusters c ON n.cluster_id = c.id
		WHERE n.deletion_time IS NULL OR n.deletion_time >= $1
	`
	rows, err := w.pool.Query(ctx, query, previousSnapshot)
	if err != nil {
		return err
	}
	defer rows.Close()

	var nodes []storage.NodeMetricRow
	var instanceTypes []string
	typeSet := make(map[string]bool)

	type nodeMeta struct {
		UID, ClusterID, Name, InstanceType, NodeFamily, Zone string
		OS, OSImage, KernelVersion                           string
		CapCPU                                               float64
		CapRAM                                               float64
		CapGPU                                               float64
		GPUType                                              string
		DiskType                                             string
		StorageSize                                          float64
		Lifecycle                                            string
		Labels                                               []byte
		Region                                               string
		Provider                                             string
	}
	var nodeList []nodeMeta
	var clusterRegion, clusterProvider string

	for rows.Next() {
		var n nodeMeta
		if err := rows.Scan(&n.UID, &n.ClusterID, &n.Name, &n.InstanceType, &n.NodeFamily, &n.Zone,
			&n.OS, &n.OSImage, &n.KernelVersion, &n.CapCPU, &n.CapRAM, &n.CapGPU, &n.GPUType,
			&n.DiskType, &n.StorageSize, &n.Lifecycle, &n.Labels, &n.Region, &n.Provider); err != nil {
			return err
		}
		if clusterRegion == "" {
			clusterRegion = n.Region
			clusterProvider = n.Provider
		}
		nodeList = append(nodeList, n)
		if !typeSet[n.InstanceType] {
			instanceTypes = append(instanceTypes, n.InstanceType)
			typeSet[n.InstanceType] = true
		}
		if n.DiskType != "" && !typeSet[n.DiskType] {
			instanceTypes = append(instanceTypes, n.DiskType)
			typeSet[n.DiskType] = true
		}
	}

	// 2. Fetch Pricing (Region-Aware)
	if clusterProvider == "" {
		clusterProvider = "azure" // Fallback
	}
	priceMap, err := w.getPricing(ctx, clusterProvider, clusterRegion, instanceTypes)
	if err != nil {
		log.Printf("Warning: Failed to fetch pricing: %v", err)
	}

	// 3. Generate Rows
	for _, n := range nodeList {
		// Normalize for lookup
		lifecycle := n.Lifecycle
		if lifecycle == "" {
			lifecycle = "on-demand"
		}
		os := strings.ToLower(n.OS)

		// Composite lookup - Try synthesized price first (fast path)
		key := n.InstanceType + "|" + lifecycle + "|" + os
		hourlyPrice := priceMap[key]

		// Fallback 1: Try on-demand if spot missing
		if hourlyPrice == 0 && lifecycle == "spot" {
			hourlyPrice = priceMap[n.InstanceType+"|on-demand|"+os]
			if hourlyPrice > 0 {
				log.Printf("PRICING FALLBACK: Spot price not found for %s, using on-demand: $%.4f/hr", n.InstanceType, hourlyPrice)
			}
		}

		// Fallback 2: Component-based calculation (CPU + RAM)
		// This handles custom machine types and missing synthesized prices
		if hourlyPrice == 0 {
			// Extract family from instance type (e.g., "n2d-standard-4" -> "n2d")
			family := extractFamily(n.InstanceType)
			if family != "" {
				cpuKey := family + "-cpu|" + lifecycle + "|" + os
				ramKey := family + "-ram|" + lifecycle + "|" + os
				cpuPrice := priceMap[cpuKey]
				ramPrice := priceMap[ramKey]

				// Try on-demand components if spot missing
				if cpuPrice == 0 && lifecycle == "spot" {
					cpuPrice = priceMap[family+"-cpu|on-demand|"+os]
					if cpuPrice > 0 {
						log.Printf("PRICING FALLBACK: Spot CPU price not found for family %s, using on-demand", family)
					}
				}
				if ramPrice == 0 && lifecycle == "spot" {
					ramPrice = priceMap[family+"-ram|on-demand|"+os]
					if ramPrice > 0 {
						log.Printf("PRICING FALLBACK: Spot RAM price not found for family %s, using on-demand", family)
					}
				}

				if cpuPrice > 0 && ramPrice > 0 {
					hourlyPrice = (n.CapCPU * cpuPrice) + (n.CapRAM * ramPrice)
					log.Printf("PRICING FALLBACK: No synthesized price for %s, using components (family=%s): $%.4f/hr (%.2f CPU*%.4f + %.2f RAM*%.4f)",
						n.InstanceType, family, hourlyPrice, n.CapCPU, cpuPrice, n.CapRAM, ramPrice)
				} else {
					log.Printf("PRICING FALLBACK WARNING: Missing component pricing for family %s (cpuPrice=%.4f, ramPrice=%.4f)", family, cpuPrice, ramPrice)
				}
			}
		}

		// Hard fallback
		if hourlyPrice == 0 {
			hourlyPrice = 0.096
			log.Printf("PRICING FALLBACK CRITICAL: No pricing found for %s (lifecycle=%s, os=%s), using hard fallback: $%.4f/hr",
				n.InstanceType, lifecycle, os, hourlyPrice)
		}

		// Add OS licensing cost if not Linux (provider-aware)
		var licenseCost float64
		osImage := strings.ToLower(n.OSImage)

		if strings.Contains(osImage, "windows") {
			// Windows licensing varies by provider
			licenseKey := "windows-server-license|on-demand|windows"
			licensePrice := priceMap[licenseKey]
			if licensePrice == 0 {
				// Provider-specific fallbacks
				switch clusterProvider {
				case "gcp":
					licensePrice = 0.04 // GCP: ~$0.04/vCPU/hr
				case "azure":
					licensePrice = 0.05 // Azure: ~$0.05/vCPU/hr (slightly higher)
				case "aws":
					licensePrice = 0.04 // AWS: ~$0.04/vCPU/hr
				default:
					licensePrice = 0.04
				}
				log.Printf("PRICING FALLBACK: Windows license price not found for %s, using fallback: $%.4f/vCPU/hr", clusterProvider, licensePrice)
			}
			licenseCost = n.CapCPU * licensePrice

		} else if strings.Contains(osImage, "rhel") || strings.Contains(osImage, "red hat") {
			// RHEL licensing: GCP includes it in instance price, Azure/AWS charge separately
			if clusterProvider == "gcp" {
				// GCP: RHEL cost is included in the instance SKU price, don't add separately
				licenseCost = 0
				log.Printf("RHEL detected on GCP - cost included in instance price, no separate license charge")
			} else {
				// Azure/AWS: RHEL is charged separately
				licenseKey := "rhel-license|on-demand|rhel"
				licensePrice := priceMap[licenseKey]
				if licensePrice == 0 {
					switch clusterProvider {
					case "azure":
						licensePrice = 0.06 // Azure RHEL: ~$0.06/vCPU/hr
					case "aws":
						licensePrice = 0.06 // AWS RHEL: ~$0.06/vCPU/hr
					default:
						licensePrice = 0.06
					}
					log.Printf("PRICING FALLBACK: RHEL license price not found for %s, using fallback: $%.4f/vCPU/hr", clusterProvider, licensePrice)
				}
				licenseCost = n.CapCPU * licensePrice
			}
		}

		var bootDiskCost float64
		if n.DiskType != "" {
			// Disks are usually indexed with OS='linux' in our catalog logic
			diskPrice := priceMap[n.DiskType+"|on-demand|linux"]
			if diskPrice == 0 {
				diskPrice = 0.08
				log.Printf("PRICING FALLBACK: Disk price not found for type %s, using fallback: $%.2f/GB/month", n.DiskType, diskPrice)
			}
			sizeGB := float64(n.StorageSize) // Already in GB from DB
			bootDiskCost = (sizeGB * diskPrice) / 730.0
		}

		// Add GPU cost (for GCP - AWS/Azure include GPU in instance SKU)
		var gpuCost float64
		if n.CapGPU > 0 && n.GPUType != "" && clusterProvider == "gcp" {
			gpuKey := n.GPUType + "|" + lifecycle + "|linux"
			gpuPrice := priceMap[gpuKey]

			// Try on-demand if spot missing
			if gpuPrice == 0 && lifecycle == "spot" {
				gpuPrice = priceMap[n.GPUType+"|on-demand|linux"]
				if gpuPrice > 0 {
					log.Printf("PRICING FALLBACK: Spot GPU price not found for %s, using on-demand: $%.4f/GPU/hr", n.GPUType, gpuPrice)
				} else {
					log.Printf("PRICING FALLBACK: Spot GPU price not found for %s, on-demand also missing, will use hard fallback", n.GPUType)
				}
			}

			if gpuPrice == 0 {
				log.Printf("PRICING FALLBACK: GPU price not found for type %s, using fallback", n.GPUType)
				// Fallback prices by GPU type
				switch {
				case strings.Contains(n.GPUType, "a100"):
					gpuPrice = 2.93 // A100 40GB
				case strings.Contains(n.GPUType, "v100"):
					gpuPrice = 2.48 // V100
				case strings.Contains(n.GPUType, "t4"):
					gpuPrice = 0.35 // T4
				case strings.Contains(n.GPUType, "l4"):
					gpuPrice = 0.60 // L4
				default:
					gpuPrice = 0.50 // Generic fallback
				}
				log.Printf("PRICING FALLBACK: GPU price not found for type %s, using fallback: $%.4f/GPU/hr", n.GPUType, gpuPrice)
			}

			gpuCost = n.CapGPU * gpuPrice
		}

		totalCost := hourlyPrice + licenseCost + bootDiskCost + gpuCost

		nodes = append(nodes, storage.NodeMetricRow{
			Timestamp:      timestamp,
			ClusterID:      n.ClusterID,
			UID:            n.UID,
			Name:           n.Name,
			InstanceType:   n.InstanceType,
			NodeFamily:     n.NodeFamily,
			Zone:           n.Zone,
			OS:             n.OS,
			OSImage:        n.OSImage,
			KernelVersion:  n.KernelVersion,
			CapacityCPU:    n.CapCPU,
			CapacityRAM:    n.CapRAM,
			CapacityGPU:    n.CapGPU,
			GPUType:        n.GPUType,
			BootDiskType:   n.DiskType,
			BootDiskSizeGB: n.StorageSize,
			Lifecycle:      lifecycle,
			BootDiskCost:   bootDiskCost,
			GPUCost:        gpuCost,
			Cost:           totalCost,
			Labels:         n.Labels,
			IndexedLabels:  w.extractIndexedLabels(n.Labels),
			// Usage is 0 for cost snapshots
		})
	}

	return store.BatchInsertNodes(ctx, nodes)
}

// snapshotPods generates cost snapshots for pods
func (w *CostSnapshotWorker) snapshotPods(ctx context.Context, timestamp time.Time) error {
	store := &storage.DB{Pool: w.pool}

	// 1. Fetch Active Pods
	previousSnapshot := timestamp.Add(-1 * time.Hour)
	query := `
		SELECT uid, cluster_id, name, namespace, node_uid, node_name,
		       request_cpu_cores, request_ram_gb, request_gpu_count, pvc_uids, labels
		FROM pods
		WHERE deletion_time IS NULL OR deletion_time >= $1
	`
	rows, err := w.pool.Query(ctx, query, previousSnapshot)
	if err != nil {
		return err
	}
	defer rows.Close()

	var pods []storage.PodMetricRow

	type podMeta struct {
		UID, ClusterID, Name, Namespace, NodeUID, NodeName string
		ReqCPU                                             float64
		ReqRAM                                             float64
		ReqGPU                                             float64
		PVCUIDs                                            []string
		Labels                                             []byte
	}
	var podList []podMeta
	var allPVCUIDs []string

	for rows.Next() {
		var p podMeta
		if err := rows.Scan(&p.UID, &p.ClusterID, &p.Name, &p.Namespace, &p.NodeUID, &p.NodeName,
			&p.ReqCPU, &p.ReqRAM, &p.ReqGPU, &p.PVCUIDs, &p.Labels); err != nil {
			return err
		}
		podList = append(podList, p)
		allPVCUIDs = append(allPVCUIDs, p.PVCUIDs...)
	}

	// 2. Fetch PVC Costs
	// We need ClusterID for GetPVCCosts. Assuming single cluster or we take ANY.
	// Actually GetPVCCosts filters by cluster. We can loop or improve GetPVCCosts to take map.
	// For simplicity, let's assume we optimize later or loop if multiple clusters.
	// But `podList` can have multiple clusters.
	// Let's grouping by ClusterID.

	podsByCluster := make(map[string][]podMeta)
	for _, p := range podList {
		podsByCluster[p.ClusterID] = append(podsByCluster[p.ClusterID], p)
	}

	for cid, pList := range podsByCluster {
		// 2. Fetch Node Costs and Allocatable resources for this cluster
		nodeDataMap := make(map[string]struct {
			CPU, RAM, GPU, Cost float64
			AllocCPU, AllocRAM  float64
		})
		nodeRows, err := w.pool.Query(ctx, `
			SELECT nm.name, nm.capacity_cpu_cores, nm.capacity_ram_gb, nm.capacity_gpu_count, nm.cost,
			       COALESCE(n.allocatable_cpu_cores, nm.capacity_cpu_cores),
			       COALESCE(n.allocatable_ram_gb, nm.capacity_ram_gb)
			FROM nodes_metrics nm
			LEFT JOIN nodes n ON nm.cluster_id = n.cluster_id AND nm.uid = n.uid
			WHERE nm.cluster_id = $1 AND nm.timestamp = $2`, cid, timestamp)
		if err == nil {
			for nodeRows.Next() {
				var name string
				var cpu, ram, gpu, cost, allocCPU, allocRAM float64
				if err := nodeRows.Scan(&name, &cpu, &ram, &gpu, &cost, &allocCPU, &allocRAM); err == nil {
					nodeDataMap[name] = struct{ CPU, RAM, GPU, Cost, AllocCPU, AllocRAM float64 }{cpu, ram, gpu, cost, allocCPU, allocRAM}
				}
			}
			nodeRows.Close()
		}

		// 1.5 Fetch PVC Name->UID mapping to resolve Pod PVC names (since pods.json has names)
		pvcNameMap, err := store.GetPVCIDMap(ctx, cid, timestamp)
		if err != nil {
			log.Printf("Failed to map PVC names for cluster %s: %v", cid, err)
			continue
		}

		var pvcUIDs []string
		for i := range pList {
			// Resolve PVC Names to UIDs
			// Note: We modify pList[i].PVCUIDs in place so subsequent loops use UIDs
			var resolvedUIDs []string
			for _, name := range pList[i].PVCUIDs {
				// Key: namespace/name
				key := pList[i].Namespace + "/" + name
				if uid, ok := pvcNameMap[key]; ok {
					resolvedUIDs = append(resolvedUIDs, uid)
				}
			}
			pList[i].PVCUIDs = resolvedUIDs
			pvcUIDs = append(pvcUIDs, resolvedUIDs...)
		}

		pvcCostMap, err := store.GetPVCCosts(ctx, cid, pvcUIDs)
		if err != nil {
			log.Printf("Failed to get PVC costs for cluster %s: %v", cid, err)
			continue
		}

		// Count how many pods use each PVC (for multi-attach cost splitting)
		pvcUsageCount := make(map[string]int)
		for _, p := range pList {
			for _, uid := range p.PVCUIDs {
				pvcUsageCount[uid]++
			}
		}

		// Track which multi-attach PVCs we've logged (to avoid spam)
		loggedPVCs := make(map[string]bool)

		for _, p := range pList {
			var totalPVCCost float64
			for _, uid := range p.PVCUIDs {
				// Split PVC cost equally among all pods using it
				pvcCost := pvcCostMap[uid]
				usageCount := pvcUsageCount[uid]
				if usageCount > 1 {
					// Multi-attach: split cost equally
					splitCost := pvcCost / float64(usageCount)
					totalPVCCost += splitCost
					// Log only once per PVC
					if !loggedPVCs[uid] {
						log.Printf("PVC %s shared by %d pods, splitting cost: $%.6f → $%.6f per pod",
							uid, usageCount, pvcCost, splitCost)
						loggedPVCs[uid] = true
					}
				} else {
					// Single pod: full cost
					totalPVCCost += pvcCost
				}
			}

			// Compute Allocation Cost using Allocatable (not Capacity)
			// Allocatable = what's actually schedulable for pods
			// This ensures sum(pod_costs) ≈ node_cost
			var allocationCost float64
			if node, ok := nodeDataMap[p.NodeName]; ok {
				if node.GPU > 0 {
					// Strict GPU Allocation
					gpuRate := node.Cost / node.GPU
					allocationCost = p.ReqGPU * gpuRate
				} else {
					// CPU Node: Weighted Allocation using ALLOCATABLE resources
					const wCPU, wRAM = 9.0, 1.0
					units := (node.AllocCPU * wCPU) + (node.AllocRAM * wRAM)

					if units > 0 {
						unitRate := node.Cost / units
						allocationCost = (p.ReqCPU * wCPU * unitRate) + (p.ReqRAM * wRAM * unitRate)
					}
				}
			}

			pods = append(pods, storage.PodMetricRow{
				Timestamp:     timestamp,
				ClusterID:     p.ClusterID,
				UID:           p.UID,
				Name:          p.Name,
				Namespace:     p.Namespace,
				NodeUID:       p.NodeName, // Link via name for consistency
				RequestCPU:    p.ReqCPU,
				RequestRAM:    p.ReqRAM,
				PVCUIDs:       p.PVCUIDs,
				Cost:          allocationCost,
				PVCCost:       totalPVCCost,
				Labels:        p.Labels,
				IndexedLabels: w.extractIndexedLabels(p.Labels),
			})
		}
	}

	return store.BatchInsertPods(ctx, pods)
}

// snapshotPVs generates cost snapshots for all active PVs
func (w *CostSnapshotWorker) snapshotPVs(ctx context.Context, timestamp time.Time) error {
	// Get all PVs that should be billed for this hour:
	// 1. Currently active (deletion_time IS NULL), OR
	// 2. Deleted within the last hour (deletion_time >= timestamp - 1 hour)
	//
	// This ensures pro-rated billing for resources deleted mid-hour.
	// Example: PV deleted at 10:25 will be included in both:
	//   - 10:00 snapshot (alive)
	//   - 11:00 snapshot (with deletion_time=10:25)
	// Billing system can calculate: 25 minutes of usage from 10:00-10:25
	previousSnapshot := timestamp.Add(-1 * time.Hour)

	query := `
		SELECT
			p.cluster_id,
			p.uid,
			p.name,
			p.pvc_uid,
			p.provisioner,
			p.disk_type,
			p.region,
			p.redundancy_type,
			p.iops,
			p.throughput_mbps,
			p.status,
			p.size_gb,
			p.labels,
			c.region as cluster_region,
			c.provider
		FROM pvs p
		JOIN clusters c ON p.cluster_id = c.id
		WHERE p.deletion_time IS NULL
		   OR p.deletion_time >= $1
	`

	rows, err := w.pool.Query(ctx, query, previousSnapshot)
	if err != nil {
		return err
	}
	defer rows.Close()

	var pvRows []storage.PVMetricRow
	var diskTypes []string
	diskTypeSet := make(map[string]bool)

	type pvData struct {
		clusterID      uuid.UUID
		uid            string
		name           string
		pvcUID         string
		provisioner    string
		diskType       string
		region         string
		redundancyType string
		iops           float64
		throughputMbps float64
		status         string
		sizeGB         float64
		labels         []byte
		clusterRegion  string
		provider       string
	}

	var pvList []pvData
	var clusterRegion, clusterProvider string
	for rows.Next() {
		var pv pvData
		if err := rows.Scan(
			&pv.clusterID, &pv.uid, &pv.name, &pv.pvcUID,
			&pv.provisioner, &pv.diskType, &pv.region, &pv.redundancyType,
			&pv.iops, &pv.throughputMbps, &pv.status, &pv.sizeGB, &pv.labels,
			&pv.clusterRegion, &pv.provider,
		); err != nil {
			return err
		}
		if clusterRegion == "" {
			clusterRegion = pv.clusterRegion
			clusterProvider = pv.provider
		}
		pvList = append(pvList, pv)

		if pv.diskType != "" {
			if !diskTypeSet[pv.diskType] {
				diskTypes = append(diskTypes, pv.diskType)
				diskTypeSet[pv.diskType] = true
			}
		}
	}

	if len(pvList) == 0 {
		// No logging "No active PVs" to avoid spam if truly empty
		return nil
	}

	// Fetch pricing for all disk types (region-aware)
	if clusterProvider == "" {
		clusterProvider = "azure" // Fallback
	}
	priceMap, err := w.getPricing(ctx, clusterProvider, clusterRegion, diskTypes)
	if err != nil {
		log.Printf("Warning: Failed to fetch pricing: %v", err)
		priceMap = make(map[string]float64)
	}

	// Generate metric rows
	for _, pv := range pvList {
		diskType := pv.diskType

		unitPrice := priceMap[diskType+"|on-demand|linux"]
		if unitPrice == 0 {
			// Fallback pricing for Azure Premium_LRS
			unitPrice = 0.08 // Monthly GB price
		}

		sizeGB := pv.sizeGB

		// Convert monthly to hourly: (sizeGB * monthlyPrice) / 730 hours
		hourlyCost := (sizeGB * unitPrice) / 730.0

		pvRows = append(pvRows, storage.PVMetricRow{
			Timestamp:      timestamp,
			ClusterID:      pv.clusterID.String(),
			UID:            pv.uid,
			Name:           pv.name,
			PVCUID:         pv.pvcUID,
			Provisioner:    pv.provisioner,
			DiskType:       diskType,
			Region:         pv.region,
			RedundancyType: pv.redundancyType,
			IOPS:           pv.iops,
			ThroughputMbps: pv.throughputMbps,
			Status:         pv.status,
			SizeGB:         sizeGB,
			Cost:           hourlyCost,
			Labels:         pv.labels,
			IndexedLabels:  w.extractIndexedLabels(pv.labels),
		})
	}

	// Insert into database
	if len(pvRows) > 0 {
		store := &storage.DB{Pool: w.pool}
		if err := store.BatchInsertPVs(ctx, pvRows); err != nil {
			return err
		}
		log.Printf("Generated %d PV cost snapshots for %s", len(pvRows), timestamp)
	}

	return nil
}

// snapshotLBs generates cost snapshots for all active LBs
func (w *CostSnapshotWorker) snapshotLBs(ctx context.Context, timestamp time.Time) error {
	// Get all LBs that should be billed for this hour:
	// 1. Currently active (deletion_time IS NULL), OR
	// 2. Deleted within the last hour (deletion_time >= timestamp - 1 hour)
	previousSnapshot := timestamp.Add(-1 * time.Hour)

	query := `
		SELECT 
			lb.cluster_id,
			lb.uid,
			lb.name,
			lb.namespace,
			lb.lb_type,
			lb.labels,
			c.region,
			c.provider
		FROM lbs lb
		JOIN clusters c ON lb.cluster_id = c.id
		WHERE lb.deletion_time IS NULL
		   OR lb.deletion_time >= $1
	`

	rows, err := w.pool.Query(ctx, query, previousSnapshot)
	if err != nil {
		return err
	}
	defer rows.Close()

	var lbRows []storage.LBMetricRow

	type lbData struct {
		clusterID uuid.UUID
		uid       string
		name      string
		namespace string
		lbType    string
		labels    []byte
		region    string
		provider  string
	}

	var lbList []lbData

	for rows.Next() {
		var lb lbData
		if err := rows.Scan(
			&lb.clusterID, &lb.uid, &lb.name, &lb.namespace, &lb.lbType, &lb.labels,
			&lb.region, &lb.provider,
		); err != nil {
			return err
		}

		lbList = append(lbList, lb)

	}

	if len(lbList) == 0 {
		return nil
	}

	// Generate metric rows
	for _, lb := range lbList {
		lbTypeStr := "bal"
		if lb.lbType != "" {
			lbTypeStr = lb.lbType
		}

		// Hardcoded default to avoid collision with "Standard" storage SKU ($0.20)
		price := 0.025

		lbRows = append(lbRows, storage.LBMetricRow{
			Timestamp:     timestamp,
			ClusterID:     lb.clusterID.String(),
			UID:           lb.uid,
			Name:          lb.name,
			Namespace:     lb.namespace,
			LBType:        lbTypeStr,
			FixedCost:     price,
			Cost:          price,
			Labels:        lb.labels,
			IndexedLabels: w.extractIndexedLabels(lb.labels),
		})
	}

	// Insert into database
	if len(lbRows) > 0 {
		store := &storage.DB{Pool: w.pool}
		if err := store.BatchInsertLBs(ctx, lbRows); err != nil {
			return err
		}
		log.Printf("Generated %d LB cost snapshots for %s", len(lbRows), timestamp)
	}

	return nil
}

// getPricing fetches pricing from the catalog (region-aware)
func (w *CostSnapshotWorker) getPricing(ctx context.Context, provider, region string, skus []string) (map[string]float64, error) {
	if len(skus) == 0 {
		return make(map[string]float64), nil
	}

	// Try exact region match first
	query := `
		SELECT sku_name, lifecycle, os, unit_price 
		FROM pricing_catalog 
		WHERE provider = $1 AND region = $2 AND sku_name = ANY($3)
	`

	rows, err := w.pool.Query(ctx, query, provider, region, skus)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	priceMap := make(map[string]float64)
	for rows.Next() {
		var sku, lifecycle, os string
		var price float64
		if err := rows.Scan(&sku, &lifecycle, &os, &price); err != nil {
			return nil, err
		}
		// Composite key
		priceMap[sku+"|"+lifecycle+"|"+os] = price
	}

	// Fallback: if no regional pricing found, try any region for the SKU
	if len(priceMap) == 0 {
		log.Printf("No pricing found for region %s, falling back to any region", region)
		fallbackQuery := `
			SELECT DISTINCT ON (sku_name, lifecycle, os) sku_name, lifecycle, os, unit_price 
			FROM pricing_catalog 
			WHERE provider = $1 AND sku_name = ANY($2)
			ORDER BY sku_name, lifecycle, os, unit_price
		`
		rows2, err := w.pool.Query(ctx, fallbackQuery, provider, skus)
		if err != nil {
			return priceMap, nil // Return empty map, not error
		}
		defer rows2.Close()
		for rows2.Next() {
			var sku, lifecycle, os string
			var price float64
			if err := rows2.Scan(&sku, &lifecycle, &os, &price); err == nil {
				priceMap[sku+"|"+lifecycle+"|"+os] = price
			}
		}
	}

	return priceMap, nil
}
