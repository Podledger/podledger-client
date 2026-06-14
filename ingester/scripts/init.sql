-- Enable TimescaleDB extension (Safe for standard Postgres)
DO $$
BEGIN
    CREATE EXTENSION IF NOT EXISTS timescaledb;
EXCEPTION WHEN OTHERS THEN
    RAISE NOTICE 'TimescaleDB extension could not be installed (likely standard Postgres). Proceeding without it.';
END $$;

-- Tenants (SaaS)
CREATE TABLE IF NOT EXISTS tenants (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name TEXT NOT NULL UNIQUE,
    created_at TIMESTAMPTZ DEFAULT NOW()
);

-- Clusters
CREATE TABLE IF NOT EXISTS clusters (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id UUID REFERENCES tenants(id),
    name TEXT NOT NULL,
    provider TEXT, -- aws, gcp, azure
    region TEXT,
    last_seen TIMESTAMPTZ,
    UNIQUE(tenant_id, name)
);

-- Pricing Catalog (Hourly Rates)
CREATE TABLE IF NOT EXISTS pricing_catalog (
    provider TEXT NOT NULL,
    region TEXT NOT NULL,
    sku_name TEXT NOT NULL,
    sku_type TEXT NOT NULL, -- compute, storage, license, loadbalancer, network, os-license
    unit_type TEXT NOT NULL DEFAULT 'hour', -- hour, gb, gb-month, request
    lifecycle TEXT NOT NULL DEFAULT 'on-demand', -- spot, on-demand
    os TEXT NOT NULL DEFAULT 'linux', -- linux, windows, rhel
    unit_price NUMERIC(10, 6) NOT NULL,
    currency TEXT DEFAULT 'USD',
    updated_at TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (provider, region, sku_name, sku_type, lifecycle, os)
);

-- Registry Tables (Latest State for Metadata Join)
CREATE TABLE IF NOT EXISTS nodes (
    cluster_id UUID NOT NULL REFERENCES clusters(id),
    uid TEXT NOT NULL,
    name TEXT,
    instance_type TEXT,
    node_family TEXT,
    zone TEXT,
    os TEXT,
    os_image TEXT,
    kernel_version TEXT,
    capacity_cpu_cores NUMERIC,
    capacity_ram_gb NUMERIC,
    capacity_gpu_count NUMERIC,
    allocatable_cpu_cores NUMERIC, -- Capacity minus system/kube reserved
    allocatable_ram_gb NUMERIC,    -- Capacity minus system reserved + eviction threshold
    gpu_type TEXT, -- For GCP: nvidia-t4, nvidia-v100, etc. For AWS/Azure: included in instance type
    boot_disk_type TEXT,
    boot_disk_size_gb NUMERIC,
    lifecycle TEXT,
    labels JSONB,
    created_at TIMESTAMPTZ, -- From K8s CreationTimestamp
    deletion_time TIMESTAMPTZ, -- From K8s DeletionTimestamp
    updated_at TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (cluster_id, uid)
);

CREATE TABLE IF NOT EXISTS pods (
    cluster_id UUID NOT NULL REFERENCES clusters(id),
    uid TEXT NOT NULL,
    name TEXT,
    namespace TEXT,
    node_uid TEXT,
    node_name TEXT, -- For cost allocation joins (since node_uid might be missing or hard to resolve)
    request_cpu_cores NUMERIC,
    request_ram_gb NUMERIC,
    request_gpu_count NUMERIC,
    pvc_uids TEXT[],
    labels JSONB,
    created_at TIMESTAMPTZ,
    deletion_time TIMESTAMPTZ,
    updated_at TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (cluster_id, uid)
);

CREATE TABLE IF NOT EXISTS pvs (
    cluster_id UUID NOT NULL REFERENCES clusters(id),
    uid TEXT NOT NULL,
    name TEXT,
    pvc_uid TEXT,
    namespace TEXT, -- Added for cost allocation
    -- PV Metadata
    provisioner TEXT,
    disk_type TEXT,
    region TEXT,
    redundancy_type TEXT,
    iops NUMERIC,
    throughput_mbps NUMERIC,
    status TEXT,
    size_gb NUMERIC,
    labels JSONB,
    created_at TIMESTAMPTZ,
    deletion_time TIMESTAMPTZ,
    updated_at TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (cluster_id, uid)
);

-- LBs Metadata (Relational)
CREATE TABLE IF NOT EXISTS lbs (
    cluster_id UUID NOT NULL REFERENCES clusters(id),
    uid TEXT NOT NULL,
    name TEXT,
    namespace TEXT,
    lb_type TEXT,
    labels JSONB,
    created_at TIMESTAMPTZ,
    deletion_time TIMESTAMPTZ,
    updated_at TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (cluster_id, uid)
);

-- Usage Tables (5-minute intervals)
CREATE TABLE IF NOT EXISTS nodes_usage (
    timestamp TIMESTAMPTZ NOT NULL,
    cluster_id UUID NOT NULL REFERENCES clusters(id),
    uid TEXT NOT NULL,
    
    usage_cpu_avg_cores NUMERIC,
    usage_cpu_max_cores NUMERIC,
    usage_ram_avg_gb NUMERIC,
    usage_ram_max_gb NUMERIC,
    
    -- GPU usage (from Prometheus/DCGM when available)
    usage_gpu_avg NUMERIC,        -- 0-100% utilization
    usage_gpu_max NUMERIC,
    usage_gpu_mem_avg_gb NUMERIC,
    usage_gpu_mem_max_gb NUMERIC,
    
    match_labels JSONB, -- For verifying label drift if needed
    UNIQUE (timestamp, cluster_id, uid)
);

CREATE TABLE IF NOT EXISTS pods_usage (
    timestamp TIMESTAMPTZ NOT NULL,
    cluster_id UUID NOT NULL REFERENCES clusters(id),
    uid TEXT NOT NULL,
    
    usage_cpu_avg_cores NUMERIC,
    usage_cpu_max_cores NUMERIC,
    usage_ram_avg_gb NUMERIC,
    usage_ram_max_gb NUMERIC,
    
    -- GPU usage (from Prometheus/DCGM when available)
    usage_gpu_avg NUMERIC,        -- 0-100% utilization
    usage_gpu_max NUMERIC,
    usage_gpu_mem_avg_gb NUMERIC,
    usage_gpu_mem_max_gb NUMERIC,
    
    UNIQUE (timestamp, cluster_id, uid)
);

-- Nodes Metrics (Hypertable)
CREATE TABLE IF NOT EXISTS nodes_metrics (
    timestamp TIMESTAMPTZ NOT NULL,
    cluster_id UUID NOT NULL REFERENCES clusters(id),
    uid TEXT NOT NULL,
    name TEXT,
    instance_type TEXT,
    node_family TEXT, -- Added for custom instance pricing audit
    zone TEXT,
    
    -- Metadata
    os TEXT,
    os_image TEXT,
    kernel_version TEXT,
    
    -- Capacity
    capacity_cpu_cores NUMERIC,
    capacity_ram_gb NUMERIC,
    capacity_gpu_count NUMERIC,
    gpu_type TEXT, -- For GCP: nvidia-t4, nvidia-v100, etc.
    
    -- Boot Disk
    boot_disk_type TEXT,
    boot_disk_size_gb NUMERIC,
    
    -- Lifecycle
    lifecycle TEXT,

    -- Cost
    cost NUMERIC(10, 6),
    boot_disk_cost NUMERIC(10, 6),
    gpu_cost NUMERIC(10, 6),
    
    indexed_labels JSONB,
    labels JSONB,
    UNIQUE (timestamp, cluster_id, uid) -- Idempotency Key
);

-- Pods Metrics (Hypertable)
CREATE TABLE IF NOT EXISTS pods_metrics (
    timestamp TIMESTAMPTZ NOT NULL,
    cluster_id UUID NOT NULL REFERENCES clusters(id),
    uid TEXT NOT NULL,
    name TEXT,
    namespace TEXT,
    node_uid TEXT,
    
    -- Resource Requests
    request_cpu_cores NUMERIC,
    request_ram_gb NUMERIC,
    request_gpu_count NUMERIC,
    
    pvc_uids TEXT[],
    cost NUMERIC(10, 6),
    pvc_cost NUMERIC(10, 6) DEFAULT 0,
    
    indexed_labels JSONB,
    labels JSONB,
    UNIQUE (timestamp, cluster_id, uid)
);

-- PV Metrics (Hypertable) - Storage Cost
CREATE TABLE IF NOT EXISTS pvs_metrics (
    timestamp TIMESTAMPTZ NOT NULL,
    cluster_id UUID NOT NULL REFERENCES clusters(id),
    uid TEXT NOT NULL,
    name TEXT,
    pvc_uid TEXT,
    namespace TEXT,
    
    -- Billing Metadata
    provisioner TEXT,
    disk_type TEXT,
    region TEXT,
    redundancy_type TEXT,
    iops NUMERIC,
    throughput_mbps NUMERIC,

    status TEXT,
    size_gb NUMERIC,
    
    -- Cost
    cost NUMERIC(10, 6),

    indexed_labels JSONB,
    labels JSONB,
    UNIQUE (timestamp, cluster_id, uid) -- Idempotency Key
);

-- PVC Metadata (Relational)
CREATE TABLE IF NOT EXISTS pvcs (
    cluster_id UUID NOT NULL REFERENCES clusters(id),
    uid TEXT NOT NULL,
    name TEXT,
    namespace TEXT,
    volume_name TEXT, -- Link to PV
    created_at TIMESTAMPTZ,
    last_seen TIMESTAMPTZ,
    deletion_time TIMESTAMPTZ,
    labels JSONB,
    PRIMARY KEY (cluster_id, uid)
);

-- LB Metrics (Hypertable) - Network Cost
CREATE TABLE IF NOT EXISTS lbs_metrics (
    timestamp TIMESTAMPTZ NOT NULL,
    cluster_id UUID NOT NULL REFERENCES clusters(id),
    uid TEXT NOT NULL,
    name TEXT,
    namespace TEXT,
    lb_type TEXT,
    
    -- Usage
    data_processed_gb NUMERIC DEFAULT 0,
    
    -- Cost
    fixed_cost NUMERIC(10, 6),
    processing_cost NUMERIC(10, 6),
    cost NUMERIC(10, 6),
    
    indexed_labels JSONB,
    labels JSONB,
    UNIQUE (timestamp, cluster_id, uid) -- Idempotency Key
);

-- Hypertable Creation (Conditional)
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_proc WHERE proname = 'create_hypertable') THEN
        PERFORM create_hypertable('nodes_usage', 'timestamp', if_not_exists => TRUE);
        PERFORM create_hypertable('pods_usage', 'timestamp', if_not_exists => TRUE);
        PERFORM create_hypertable('nodes_metrics', 'timestamp', if_not_exists => TRUE);
        PERFORM create_hypertable('pods_metrics', 'timestamp', if_not_exists => TRUE);
        PERFORM create_hypertable('pvs_metrics', 'timestamp', if_not_exists => TRUE);
        PERFORM create_hypertable('lbs_metrics', 'timestamp', if_not_exists => TRUE);
    ELSE
        RAISE NOTICE 'TimescaleDB extension not found, skipping hypertable creation (running continuously as standard tables)';
    END IF;
END $$;

-- Indexes
CREATE INDEX ON nodes_metrics (cluster_id, timestamp DESC);
CREATE INDEX ON nodes_metrics USING GIN (indexed_labels);

CREATE INDEX ON pods_metrics (cluster_id, timestamp DESC);
CREATE INDEX ON pods_metrics USING GIN (indexed_labels);

CREATE INDEX ON pvs_metrics (cluster_id, timestamp DESC);
CREATE INDEX ON pvs_metrics USING GIN (indexed_labels);

CREATE INDEX ON lbs_metrics (cluster_id, timestamp DESC);
CREATE INDEX ON lbs_metrics USING GIN (indexed_labels);

-- Smart Polling Watermarks
-- Stores the last-scanned object LastModified time per bucket.
-- On each poll cycle, we only process objects with LastModified > watermark.
CREATE TABLE IF NOT EXISTS watcher_watermarks (
    bucket_id TEXT PRIMARY KEY,           -- e.g. "s3://my-bucket" or "azure://account/container"
    last_modified TIMESTAMPTZ NOT NULL,   -- highest LastModified seen so far
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

