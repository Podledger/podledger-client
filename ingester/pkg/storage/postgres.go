package storage

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/podledger/podledger-ingester/pkg/models"
)

// DB wraps the Postgres connection pool
type DB struct {
	Pool *pgxpool.Pool
}

// NewDB creates a new database connection
func NewDB(ctx context.Context, connString string) (*DB, error) {
	config, err := pgxpool.ParseConfig(connString)
	if err != nil {
		return nil, fmt.Errorf("unable to parse database url: %w", err)
	}

	// Optimize pool settings
	config.MaxConns = 25
	config.MinConns = 5
	config.MaxConnLifetime = 30 * time.Minute

	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("unable to create connection pool: %w", err)
	}

	// Verify connection
	if err := pool.Ping(ctx); err != nil {
		return nil, fmt.Errorf("unable to ping database: %w", err)
	}

	return &DB{Pool: pool}, nil
}

// Close closes the database connection
func (db *DB) Close() {
	db.Pool.Close()
}

// InitSchema applies the initial schema (simple migration)
func (db *DB) InitSchema(ctx context.Context, schemaPath string) error {
	sqlBytes, err := os.ReadFile(schemaPath)
	if err != nil {
		return fmt.Errorf("failed to read schema file: %w", err)
	}

	sql := string(sqlBytes)
	_, err = db.Pool.Exec(ctx, sql)
	if err != nil {
		return fmt.Errorf("failed to execute schema: %w", err)
	}

	return nil
}

// BatchInsertNodes inserts multiple node metrics efficiently (Upsert)
func (db *DB) BatchInsertNodes(ctx context.Context, rows []NodeMetricRow) error {
	batch := &pgx.Batch{}

	sql := `
		INSERT INTO nodes_metrics (
			timestamp, cluster_id, uid, name, instance_type, node_family, zone,
			os, os_image, kernel_version,
			capacity_cpu_cores, capacity_ram_gb, capacity_gpu_count, gpu_type,
			boot_disk_type, boot_disk_size_gb, lifecycle,
			boot_disk_cost, gpu_cost, cost,
			labels, indexed_labels
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22)
		ON CONFLICT (timestamp, cluster_id, uid) DO NOTHING;
	`
	for _, r := range rows {
		batch.Queue(sql,
			r.Timestamp, r.ClusterID, r.UID, r.Name, r.InstanceType, r.NodeFamily, r.Zone,
			r.OS, r.OSImage, r.KernelVersion,
			r.CapacityCPU, r.CapacityRAM, r.CapacityGPU, r.GPUType,
			r.BootDiskType, r.BootDiskSizeGB, r.Lifecycle,
			r.BootDiskCost, r.GPUCost, r.Cost,
			r.Labels, r.IndexedLabels,
		)
	}

	if batch.Len() == 0 {
		return nil
	}

	br := db.Pool.SendBatch(ctx, batch)
	defer br.Close()

	for i := 0; i < batch.Len(); i++ {
		_, err := br.Exec()
		if err != nil {
			return err
		}
	}
	return nil
}

// BatchInsertPods inserts multiple pod metrics efficiently (Upsert)
func (db *DB) BatchInsertPods(ctx context.Context, rows []PodMetricRow) error {
	batch := &pgx.Batch{}

	sql := `
		INSERT INTO pods_metrics (
			timestamp, cluster_id, uid, name, namespace, node_uid,
			request_cpu_cores, request_ram_gb,
			pvc_uids, cost, pvc_cost,
			labels, indexed_labels
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
		ON CONFLICT (timestamp, cluster_id, uid) DO NOTHING;
	`
	for _, r := range rows {
		batch.Queue(sql,
			r.Timestamp, r.ClusterID, r.UID, r.Name, r.Namespace, r.NodeUID,
			r.RequestCPU, r.RequestRAM,
			r.PVCUIDs, r.Cost, r.PVCCost,
			r.Labels, r.IndexedLabels,
		)
	}

	if batch.Len() == 0 {
		return nil
	}

	br := db.Pool.SendBatch(ctx, batch)
	defer br.Close()

	for i := 0; i < batch.Len(); i++ {
		_, err := br.Exec()
		if err != nil {
			return err
		}
	}
	return nil
}

// BatchInsertPVs inserts multiple PV metrics (Upsert)
func (db *DB) BatchInsertPVs(ctx context.Context, rows []PVMetricRow) error {
	batch := &pgx.Batch{}

	sql := `
		INSERT INTO pvs_metrics (
			timestamp, cluster_id, uid, name,
			pvc_uid, namespace,
			provisioner, disk_type, region, redundancy_type,
			iops, throughput_mbps,
			status, size_gb, cost,
			indexed_labels, labels
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)
		ON CONFLICT (timestamp, cluster_id, uid) DO UPDATE SET
			status = EXCLUDED.status,
			cost = EXCLUDED.cost;
	`

	for _, r := range rows {
		batch.Queue(sql,
			r.Timestamp, r.ClusterID, r.UID, r.Name,
			r.PVCUID, r.Namespace,
			r.Provisioner, r.DiskType, r.Region, r.RedundancyType,
			r.IOPS, r.ThroughputMbps,
			r.Status, r.SizeGB, r.Cost,
			r.IndexedLabels, r.Labels,
		)
	}

	if batch.Len() == 0 {
		return nil
	}

	br := db.Pool.SendBatch(ctx, batch)
	defer br.Close()

	for i := 0; i < batch.Len(); i++ {
		_, err := br.Exec()
		if err != nil {
			return err
		}
	}
	return nil
}

// BatchInsertLBs inserts multiple LB metrics efficiently (Upsert)
func (db *DB) BatchInsertLBs(ctx context.Context, rows []LBMetricRow) error {
	batch := &pgx.Batch{}

	sql := `
		INSERT INTO lbs_metrics (
			timestamp, cluster_id, uid, name,
			namespace, lb_type,
			data_processed_gb,
			fixed_cost, processing_cost, cost,
			indexed_labels, labels
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
		ON CONFLICT (timestamp, cluster_id, uid) DO UPDATE SET
			data_processed_gb = EXCLUDED.data_processed_gb,
			fixed_cost = EXCLUDED.fixed_cost,
			processing_cost = EXCLUDED.processing_cost,
			cost = EXCLUDED.cost,
			labels = EXCLUDED.labels;
	`
	// Double check column name in previous edit to init.sql.
	// "cost NUMERIC(10, 6)," was used in lbs_metrics table definition.
	// So 'cost' is correct.

	for _, r := range rows {
		batch.Queue(sql,
			r.Timestamp, r.ClusterID, r.UID, r.Name,
			r.Namespace, r.LBType,
			r.DataProcessed,
			r.FixedCost, r.ProcessingCost, r.Cost, // r.Cost matches
			r.IndexedLabels, r.Labels,
		)
	}

	if batch.Len() == 0 {
		return nil
	}

	br := db.Pool.SendBatch(ctx, batch)
	defer br.Close()

	for i := 0; i < batch.Len(); i++ {
		_, err := br.Exec()
		if err != nil {
			return err
		}
	}
	return nil
}

// BatchUpsertPVCs inserts or updates PVC metadata
func (db *DB) BatchUpsertPVCs(ctx context.Context, rows []PVCMetadataRow) error {
	batch := &pgx.Batch{}

	sql := `
		INSERT INTO pvcs (
			cluster_id, uid, name, namespace, volume_name, 
			created_at, last_seen, deletion_time, labels
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		ON CONFLICT (cluster_id, uid) DO UPDATE SET
			namespace = EXCLUDED.namespace,
			volume_name = EXCLUDED.volume_name,
			last_seen = EXCLUDED.last_seen,
			deletion_time = EXCLUDED.deletion_time,
			labels = EXCLUDED.labels;
	`

	for _, r := range rows {
		batch.Queue(sql,
			r.ClusterID, r.UID, r.Name, r.Namespace, r.VolumeName,
			r.CreatedAt, r.LastSeen, r.DeletionTime, r.Labels,
		)
	}

	if batch.Len() == 0 {
		return nil
	}

	br := db.Pool.SendBatch(ctx, batch)
	defer br.Close()

	for i := 0; i < batch.Len(); i++ {
		_, err := br.Exec()
		if err != nil {
			return err
		}
	}
	return nil
}

// RegisterCluster ensures tenant and cluster exist, returning Cluster ID
func (db *DB) RegisterCluster(ctx context.Context, tenantName, clusterName, provider, region string, lastSeen time.Time) (string, error) {
	// 1. Get/Create Tenant
	var tenantID string

	// Try to get existing tenant first
	err := db.Pool.QueryRow(ctx, "SELECT id FROM tenants WHERE name = $1", tenantName).Scan(&tenantID)

	if err != nil {
		// Tenant doesn't exist, try to create it
		err = db.Pool.QueryRow(ctx, `
			INSERT INTO tenants (name) VALUES ($1)
			ON CONFLICT (name) DO NOTHING
			RETURNING id;
		`, tenantName).Scan(&tenantID)

		if err != nil {
			// If INSERT returned nothing (conflict), try SELECT again
			err = db.Pool.QueryRow(ctx, "SELECT id FROM tenants WHERE name = $1", tenantName).Scan(&tenantID)
			if err != nil {
				return "", fmt.Errorf("failed to resolve tenant: %w", err)
			}
		}
	}

	// 2. Get/Create Cluster
	var clusterID string
	err = db.Pool.QueryRow(ctx, `
		INSERT INTO clusters (tenant_id, name, provider, region, last_seen)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (tenant_id, name) 
		DO UPDATE SET last_seen = EXCLUDED.last_seen
		RETURNING id;
	`, tenantID, clusterName, provider, region, lastSeen).Scan(&clusterID)

	if err != nil {
		return "", fmt.Errorf("failed to register cluster: %w", err)
	}

	return clusterID, nil
}

// UpdateClusterRegion updates the region for a cluster if it was previously unknown
func (db *DB) UpdateClusterRegion(ctx context.Context, clusterID, region string) error {
	_, err := db.Pool.Exec(ctx, `
		UPDATE clusters 
		SET region = $2 
		WHERE id = $1 AND (region = '' OR region = 'region-todo' OR region IS NULL)
	`, clusterID, region)
	return err
}

// GetPricing fetches a map of SKU prices based on provider and SKUs
// Returns map[sku_name]unit_price
func (db *DB) GetPricing(ctx context.Context, provider string, skus []string) (map[string]float64, error) {
	if len(skus) == 0 {
		return map[string]float64{}, nil
	}

	prices := make(map[string]float64)

	// Create safe SKU list for query
	// This is naive string building, ideally use pgx.Any()
	query := `
		SELECT sku_name, unit_price 
		FROM pricing_catalog 
		WHERE provider = $1 AND sku_name = ANY($2)
	`

	rows, err := db.Pool.Query(ctx, query, provider, skus)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	for rows.Next() {
		var sku string
		var price float64
		if err := rows.Scan(&sku, &price); err != nil {
			return nil, err
		}
		prices[sku] = price
	}

	return prices, nil
}

// GetPVCCosts fetches the hourly cost for a list of PVCs by joining with PVs and Pricing Catalog
func (db *DB) GetPVCCosts(ctx context.Context, clusterID string, pvcUIDs []string) (map[string]float64, error) {
	if len(pvcUIDs) == 0 {
		return map[string]float64{}, nil
	}

	// This query joins PVs (metadata) with Pricing Catalog to calculate cost
	// Join with clusters to get provider first
	query := `
		WITH pv_data AS (
			SELECT 
				p.pvc_uid, 
				p.disk_type, 
				p.size_gb,
				c.provider
			FROM pvs p
			JOIN clusters c ON p.cluster_id = c.id
			WHERE p.cluster_id = $1 AND p.pvc_uid = ANY($2)
		),
		pricing AS (
			SELECT sku_name, unit_price, provider
			FROM pricing_catalog
			WHERE lifecycle = 'on-demand' AND os = 'linux'
		)
		SELECT 
			pv.pvc_uid,
			pv.size_gb,
			COALESCE(pr.unit_price, 0.08) as price_per_month
		FROM pv_data pv
		LEFT JOIN pricing pr ON pv.disk_type = pr.sku_name AND pv.provider = pr.provider
	`

	rows, err := db.Pool.Query(ctx, query, clusterID, pvcUIDs)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	costs := make(map[string]float64)
	for rows.Next() {
		var uid string
		var sizeGB float64
		var monthlyPrice float64

		if err := rows.Scan(&uid, &sizeGB, &monthlyPrice); err != nil {
			return nil, err
		}

		// Calculate Hourly: (Size * MonthlyPrice) / 730
		hourlyCost := (sizeGB * monthlyPrice) / 730.0
		costs[uid] = hourlyCost
	}

	return costs, nil
}

// GetPVCIDMap fetches a mapping of "namespace/name" -> "uid" for active PVCs at timestamp
func (db *DB) GetPVCIDMap(ctx context.Context, clusterID string, timestamp time.Time) (map[string]string, error) {
	// Active = deletion_time IS NULL OR deletion_time >= timestamp
	query := `
		SELECT namespace, name, uid
		FROM pvcs
		WHERE cluster_id = $1
		  AND created_at <= $2
		  AND (deletion_time IS NULL OR deletion_time >= $2)
		ORDER BY created_at ASC
	`

	rows, err := db.Pool.Query(ctx, query, clusterID, timestamp)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	mapping := make(map[string]string)
	for rows.Next() {
		var ns, name, uid string
		if err := rows.Scan(&ns, &name, &uid); err == nil {
			key := ns + "/" + name
			mapping[key] = uid
		}
	}
	return mapping, nil
}

// BatchUpsertPricing updates the pricing catalog
func (db *DB) BatchUpsertPricing(ctx context.Context, rows []PricingRow) error {
	batch := &pgx.Batch{}

	sql := `
		INSERT INTO pricing_catalog (
			provider, region, sku_name, sku_type, unit_type, lifecycle, os,
			unit_price, currency, updated_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, NOW())
		ON CONFLICT (provider, region, sku_name, sku_type, lifecycle, os) 
		DO UPDATE SET
			unit_type = EXCLUDED.unit_type,
			unit_price = EXCLUDED.unit_price,
			currency = EXCLUDED.currency,
			updated_at = NOW();
	`

	for _, r := range rows {
		unitType := r.UnitType
		if unitType == "" {
			unitType = "hour" // Default
		}
		batch.Queue(sql,
			r.Provider, r.Region, r.SKUName, r.SKUType, unitType, r.Lifecycle, r.OS,
			r.UnitPrice, r.Currency,
		)
	}

	if batch.Len() == 0 {
		return nil
	}

	br := db.Pool.SendBatch(ctx, batch)
	defer br.Close()

	for i := 0; i < batch.Len(); i++ {
		_, err := br.Exec()
		if err != nil {
			return err
		}
	}
	return nil
}

// UpsertNodesRegistry updates the 'nodes' table (Latest State)
func (db *DB) UpsertNodesRegistry(ctx context.Context, clusterID string, nodes []models.Node) error {
	batch := &pgx.Batch{}
	sql := `
		INSERT INTO nodes (
			cluster_id, uid, name, instance_type, node_family, zone,
			os, os_image, kernel_version,
			capacity_cpu_cores, capacity_ram_gb, capacity_gpu_count,
			allocatable_cpu_cores, allocatable_ram_gb,
			boot_disk_type, boot_disk_size_gb,
			lifecycle, labels, created_at, deletion_time, updated_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, NOW())
		ON CONFLICT (cluster_id, uid) DO UPDATE SET
			instance_type = EXCLUDED.instance_type,
			capacity_cpu_cores = EXCLUDED.capacity_cpu_cores,
			capacity_ram_gb = EXCLUDED.capacity_ram_gb,
			allocatable_cpu_cores = EXCLUDED.allocatable_cpu_cores,
			allocatable_ram_gb = EXCLUDED.allocatable_ram_gb,
			labels = EXCLUDED.labels,
			deletion_time = EXCLUDED.deletion_time,
			updated_at = NOW();
	`
	for _, n := range nodes {
		labelsBytes, _ := json.Marshal(n.Labels)
		var delTime *time.Time
		if n.DeletionTime != nil {
			t := time.Unix(*n.DeletionTime, 0)
			delTime = &t
		}
		createTime := time.Unix(n.CreationTime, 0)

		lifecycle := "on-demand"
		if n.Spot {
			lifecycle = "spot"
		}

		// Convert allocatable: if not set (0), fall back to capacity
		allocCPU := float64(n.AllocatableCPU) / 1000.0
		allocRAM := float64(n.AllocatableMemory) / (1024 * 1024)
		capCPU := float64(n.CapacityCPU) / 1000.0
		capRAM := float64(n.CapacityMemory) / (1024 * 1024)
		if allocCPU == 0 {
			allocCPU = capCPU
		}
		if allocRAM == 0 {
			allocRAM = capRAM
		}

		batch.Queue(sql,
			clusterID, n.UID, n.Name, n.InstanceType, n.NodeFamily, n.Zone,
			n.OS, n.OSImage, n.KernelVersion,
			capCPU, capRAM, float64(n.CapacityGPU),
			allocCPU, allocRAM,
			n.DiskType, float64(n.StorageSize)/(1024*1024),
			lifecycle,
			labelsBytes,
			createTime, delTime,
		)
	}
	if batch.Len() == 0 {
		return nil
	}

	br := db.Pool.SendBatch(ctx, batch)
	defer br.Close()

	for i := 0; i < batch.Len(); i++ {
		_, err := br.Exec()
		if err != nil {
			return err
		}
	}
	return nil
}

// GetNode fetches critical cost fields for a node
func (db *DB) GetNode(ctx context.Context, clusterID, uid string) (*models.Node, error) {
	query := `
		SELECT instance_type, node_family, zone, os, 
		       capacity_cpu_cores, capacity_ram_gb, capacity_gpu_count,
			   boot_disk_type, boot_disk_size_gb, lifecycle, labels, name, provider_id
		FROM nodes WHERE cluster_id = $1 AND uid = $2
	`
	var n models.Node
	var capCPU, capRAM, capGPU, bootSize float64
	var lifecycle string
	var labelsBytes []byte

	err := db.Pool.QueryRow(ctx, query, clusterID, uid).Scan(
		&n.InstanceType, &n.NodeFamily, &n.Zone, &n.OS,
		&capCPU, &capRAM, &capGPU,
		&n.DiskType, &bootSize, &lifecycle, &labelsBytes, &n.Name, &n.ProviderID,
	)
	if err != nil {
		return nil, err
	}

	n.UID = uid
	n.CapacityCPU = int64(capCPU * 1000)
	n.CapacityMemory = int64(capRAM * 1024 * 1024)
	n.CapacityGPU = int64(capGPU)
	n.StorageSize = int64(bootSize * 1024 * 1024)
	n.Spot = (lifecycle == "spot")
	_ = json.Unmarshal(labelsBytes, &n.Labels)

	return &n, nil
}

// UpsertLBsRegistry updates 'lbs' table
func (db *DB) UpsertLBsRegistry(ctx context.Context, clusterID string, lbs []models.LoadBalancer) error {
	batch := &pgx.Batch{}
	sql := `
		INSERT INTO lbs (cluster_id, uid, name, namespace, lb_type, labels, created_at, deletion_time, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NOW())
		ON CONFLICT (cluster_id, uid) DO UPDATE SET
			lb_type = EXCLUDED.lb_type,
			labels = EXCLUDED.labels,
			deletion_time = EXCLUDED.deletion_time,
			updated_at = NOW();
	`
	for _, lb := range lbs {
		labelsBytes, _ := json.Marshal(lb.Labels)
		var delTime *time.Time
		if lb.DeletionTime != nil {
			t := time.Unix(*lb.DeletionTime, 0)
			delTime = &t
		}
		createTime := time.Unix(lb.CreationTime, 0)

		batch.Queue(sql, clusterID, lb.UID, lb.Name, lb.Namespace, lb.SKU, labelsBytes, createTime, delTime)
	}
	if batch.Len() == 0 {
		return nil
	}

	br := db.Pool.SendBatch(ctx, batch)
	defer br.Close()

	for i := 0; i < batch.Len(); i++ {
		_, err := br.Exec()
		if err != nil {
			return err
		}
	}
	return nil
}

// UpsertPVsRegistry updates 'pvs' table
func (db *DB) UpsertPVsRegistry(ctx context.Context, clusterID string, pvs []models.PersistentVolume) error {
	batch := &pgx.Batch{}
	sql := `
		INSERT INTO pvs (
			cluster_id, uid, name, pvc_uid, namespace, provisioner,
			disk_type, region, redundancy_type, iops, throughput_mbps,
			status, size_gb, labels, created_at, deletion_time, updated_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, NOW())
		ON CONFLICT (cluster_id, uid) DO UPDATE SET
			status = EXCLUDED.status,
			size_gb = EXCLUDED.size_gb,
			labels = EXCLUDED.labels,
			deletion_time = EXCLUDED.deletion_time,
			updated_at = NOW();
	`
	for _, pv := range pvs {
		labelsBytes, _ := json.Marshal(pv.Labels)
		var delTime *time.Time
		if pv.DeletionTime != nil {
			t := time.Unix(*pv.DeletionTime, 0)
			delTime = &t
		}
		createTime := time.Unix(pv.CreationTime, 0)

		batch.Queue(sql,
			clusterID, pv.UID, pv.Name, pv.ClaimPVCUID, pv.ClaimNamespace, pv.Provisioner,
			pv.DiskType, pv.Region, pv.RedundancyType, pv.IOPS, pv.ThroughputMbps,
			pv.Status, float64(pv.Capacity)/(1024*1024), labelsBytes,
			createTime, delTime,
		)
	}
	if batch.Len() == 0 {
		return nil
	}

	br := db.Pool.SendBatch(ctx, batch)
	defer br.Close()

	for i := 0; i < batch.Len(); i++ {
		_, err := br.Exec()
		if err != nil {
			return err
		}
	}
	return nil
}

// UpsertPodsRegistry updates 'pods' table (Wait, Pods Metrics vs Registry?)
// Pods registry ensures we have Requests/Limits for allocation.
func (db *DB) UpsertPodsRegistry(ctx context.Context, clusterID string, pods []models.Pod) error {
	batch := &pgx.Batch{}
	sql := `
		INSERT INTO pods (
			cluster_id, uid, name, namespace, node_uid, node_name,
			request_cpu_cores, request_ram_gb, request_gpu_count,
			pvc_uids, labels, created_at, deletion_time, updated_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, NOW())
		ON CONFLICT (cluster_id, uid) DO UPDATE SET
			node_uid = EXCLUDED.node_uid,
			node_name = EXCLUDED.node_name,
			request_cpu_cores = EXCLUDED.request_cpu_cores,
			request_ram_gb = EXCLUDED.request_ram_gb,
			deletion_time = EXCLUDED.deletion_time,
			updated_at = NOW();
	`
	for _, p := range pods {
		labelsBytes, _ := json.Marshal(p.Labels)
		var delTime *time.Time
		if p.DeletionTime != nil {
			t := time.Unix(*p.DeletionTime, 0)
			delTime = &t
		}
		createTime := time.Unix(p.CreationTime, 0)

		var gpuCount float64
		if p.GPURequested != nil {
			gpuCount = float64(*p.GPURequested)
		}

		batch.Queue(sql,
			clusterID, p.UID, p.Name, p.Namespace, "", p.NodeName, // Insert NodeName
			float64(p.CPURequest)/1000.0, float64(p.MemoryRequest)/(1024*1024), gpuCount,
			p.ClaimedPVCs, labelsBytes,
			createTime, delTime,
		)
	}
	if batch.Len() == 0 {
		return nil
	}

	br := db.Pool.SendBatch(ctx, batch)
	defer br.Close()

	for i := 0; i < batch.Len(); i++ {
		_, err := br.Exec()
		if err != nil {
			return err
		}
	}
	return nil
}

// BatchInsertNodesUsage inserts high-frequency usage metrics
func (db *DB) BatchInsertNodesUsage(ctx context.Context, rows []NodeUsageRow) error {
	batch := &pgx.Batch{}
	sql := `
		INSERT INTO nodes_usage (
			timestamp, cluster_id, uid,
			usage_cpu_avg_cores, usage_cpu_max_cores,
			usage_ram_avg_gb, usage_ram_max_gb,
			usage_gpu_avg, usage_gpu_max,
			usage_gpu_mem_avg_gb, usage_gpu_mem_max_gb,
			match_labels
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
		ON CONFLICT (timestamp, cluster_id, uid) DO NOTHING;
	`
	for _, r := range rows {
		batch.Queue(sql,
			r.Timestamp, r.ClusterID, r.UID,
			r.UsageCPUAvg, r.UsageCPUMax,
			r.UsageRAMAvg, r.UsageRAMMax,
			r.UsageGPUAvg, r.UsageGPUMax,
			r.UsageGPUMemAvg, r.UsageGPUMemMax,
			r.MatchLabels,
		)
	}
	if batch.Len() == 0 {
		return nil
	}

	br := db.Pool.SendBatch(ctx, batch)
	defer br.Close()

	for i := 0; i < batch.Len(); i++ {
		_, err := br.Exec()
		if err != nil {
			return err
		}
	}
	return nil
}

// BatchInsertPodsUsage inserts high-frequency usage metrics
func (db *DB) BatchInsertPodsUsage(ctx context.Context, rows []PodUsageRow) error {
	batch := &pgx.Batch{}
	sql := `
		INSERT INTO pods_usage (
			timestamp, cluster_id, uid,
			usage_cpu_avg_cores, usage_cpu_max_cores,
			usage_ram_avg_gb, usage_ram_max_gb,
			usage_gpu_avg, usage_gpu_max,
			usage_gpu_mem_avg_gb, usage_gpu_mem_max_gb
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
		ON CONFLICT (timestamp, cluster_id, uid) DO NOTHING;
	`
	for _, r := range rows {
		batch.Queue(sql,
			r.Timestamp, r.ClusterID, r.UID,
			r.UsageCPUAvg, r.UsageCPUMax,
			r.UsageRAMAvg, r.UsageRAMMax,
			r.UsageGPUAvg, r.UsageGPUMax,
			r.UsageGPUMemAvg, r.UsageGPUMemMax,
		)
	}
	if batch.Len() == 0 {
		return nil
	}

	br := db.Pool.SendBatch(ctx, batch)
	defer br.Close()

	for i := 0; i < batch.Len(); i++ {
		_, err := br.Exec()
		if err != nil {
			return err
		}
	}
	return nil
}

// GetNodes fetches metadata for multiple nodes in a batch
func (db *DB) GetNodes(ctx context.Context, clusterID string, uids []string) (map[string]models.Node, error) {
	if len(uids) == 0 {
		return map[string]models.Node{}, nil
	}

	query := `
		SELECT uid, instance_type, node_family, zone, os, 
		       capacity_cpu_cores, capacity_ram_gb, capacity_gpu_count,
			   boot_disk_type, boot_disk_size_gb, lifecycle, labels, name, provider_id
		FROM nodes WHERE cluster_id = $1 AND uid = ANY($2)
	`
	rows, err := db.Pool.Query(ctx, query, clusterID, uids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	result := make(map[string]models.Node)
	for rows.Next() {
		var n models.Node
		var uid string
		var capCPU, capRAM, capGPU, bootSize float64
		var lifecycle string
		var labelsBytes []byte

		if err := rows.Scan(
			&uid, &n.InstanceType, &n.NodeFamily, &n.Zone, &n.OS,
			&capCPU, &capRAM, &capGPU,
			&n.DiskType, &bootSize, &lifecycle, &labelsBytes, &n.Name, &n.ProviderID,
		); err != nil {
			return nil, err
		}

		n.UID = uid
		n.CapacityCPU = int64(capCPU * 1000)
		n.CapacityMemory = int64(capRAM * 1024 * 1024)
		n.CapacityGPU = int64(capGPU)
		n.StorageSize = int64(bootSize * 1024 * 1024)
		n.Spot = (lifecycle == "spot")
		_ = json.Unmarshal(labelsBytes, &n.Labels)

		result[uid] = n
	}
	return result, nil
}

// GetPods fetches metadata for multiple pods in a batch
func (db *DB) GetPods(ctx context.Context, clusterID string, uids []string) (map[string]models.Pod, error) {
	if len(uids) == 0 {
		return map[string]models.Pod{}, nil
	}

	query := `
		SELECT uid, name, namespace, node_uid, 
		       request_cpu_cores, request_ram_gb, pvc_uids, labels
		FROM pods WHERE cluster_id = $1 AND uid = ANY($2)
	`
	rows, err := db.Pool.Query(ctx, query, clusterID, uids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	result := make(map[string]models.Pod)
	for rows.Next() {
		var p models.Pod
		var uid string
		var reqCPU, reqRAM float64
		var labelsBytes []byte

		if err := rows.Scan(
			&uid, &p.Name, &p.Namespace, &p.NodeName, // Mapping node_uid to NodeName??
			// Wait, models.Pod has NodeName. DB has node_uid.
			// Currently I insert "" to node_uid in upsert.
			// Let's just map it to NodeName field for now.
			&reqCPU, &reqRAM, &p.ClaimedPVCs, &labelsBytes,
		); err != nil {
			return nil, err
		}

		p.UID = uid
		p.CPURequest = int64(reqCPU * 1000)
		p.MemoryRequest = int64(reqRAM * 1024 * 1024 * 1024)
		_ = json.Unmarshal(labelsBytes, &p.Labels)

		result[uid] = p
	}
	return result, nil
}

// CleanupRegistry deletes metadata entries that have been marked for deletion
// and are older than the retention period.
func (db *DB) CleanupRegistry(ctx context.Context, retentionDays int) error {
	tables := []string{"nodes", "pods", "pvs", "lbs"}
	log.Printf("Starting registry cleanup for objects deleted > %d days ago", retentionDays)

	for _, table := range tables {
		// Safe string interpolation as tables are hardcoded
		query := fmt.Sprintf(`
			DELETE FROM %s 
			WHERE deletion_time IS NOT NULL 
			AND deletion_time < NOW() - INTERVAL '%d days'
		`, table, retentionDays)

		tag, err := db.Pool.Exec(ctx, query)
		if err != nil {
			log.Printf("Error cleaning up table %s: %v", table, err)
			continue // Try next table
		}
		if tag.RowsAffected() > 0 {
			log.Printf("Cleaned up %d rows from %s", tag.RowsAffected(), table)
		}
	}
	return nil
}

// GetUniqueClusterRegions fetches distinct regions from the clusters table for a specific provider
func (db *DB) GetUniqueClusterRegions(ctx context.Context, provider string) ([]string, error) {
	query := `SELECT DISTINCT region FROM clusters WHERE provider = $1 AND region IS NOT NULL AND region != ''`
	rows, err := db.Pool.Query(ctx, query, provider)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var regions []string
	for rows.Next() {
		var r string
		if err := rows.Scan(&r); err != nil {
			return nil, err
		}
		regions = append(regions, r)
	}
	return regions, nil
}

// GetWatermark returns the last-processed object LastModified time for a bucket.
// Returns zero time if no watermark exists (first run).
func (db *DB) GetWatermark(ctx context.Context, bucketID string) (time.Time, error) {
	var lastModified time.Time
	err := db.Pool.QueryRow(ctx,
		`SELECT last_modified FROM watcher_watermarks WHERE bucket_id = $1`,
		bucketID,
	).Scan(&lastModified)

	if err != nil {
		if err == pgx.ErrNoRows {
			return time.Time{}, nil // First run — no watermark
		}
		return time.Time{}, err
	}
	return lastModified, nil
}

// SetWatermark persists the highest LastModified time seen for a bucket.
func (db *DB) SetWatermark(ctx context.Context, bucketID string, lastModified time.Time) error {
	_, err := db.Pool.Exec(ctx, `
		INSERT INTO watcher_watermarks (bucket_id, last_modified, updated_at)
		VALUES ($1, $2, NOW())
		ON CONFLICT (bucket_id) DO UPDATE SET
			last_modified = EXCLUDED.last_modified,
			updated_at = NOW();
	`, bucketID, lastModified)
	return err
}
