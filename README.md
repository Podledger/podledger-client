# Podledger Client Platform

Podledger Client Platform is divided into two components

- Data Uploader: watches Kubernetes resources and periodically uploads metadata and usage snapshots to cloud storage.
- Ingester: watches those cloud objects, enriches with cloud pricing, and stores cost snapshots in PostgreSQL/TimescaleDB-ready schema.

This repository contains both components:

- `datauploader/` - Kubernetes collector and snapshot uploader
- `ingester/` - Cloud object ingester, pricing sync worker, and cost snapshot writer

## Why This Exists

This split architecture helps separate concerns:

- Cluster-local collection stays lightweight and provider-agnostic.
- Central ingestion/pricing can run once per environment and process multiple clusters.
- Storage and analytics schemas can evolve independently from in-cluster collectors.

## High-Level Architecture

```mermaid
flowchart LR
  subgraph K8s["Kubernetes Cluster"]
    N[Nodes]
    P[Pods]
    PV[PVs]
    PVC[PVCs]
    LB[LoadBalancers]
    DU[Data Uploader]
    N --> DU
    P --> DU
    PV --> DU
    PVC --> DU
    LB --> DU
  end

  DU -->|"tenant/cluster/costmetadata/<epoch>/*.json\ntenant/cluster/metrics/<epoch>/*.json"| CS[(Cloud Storage\nS3 / Blob / GCS)]

  subgraph Ingest["Ingestion Plane"]
    W[Cloud Watcher]
    PR[Processor]
    PW[Pricing Worker]
    CW[Cost Snapshot Worker]
    DB[(PostgreSQL / TimescaleDB)]

    CS --> W --> PR --> DB
    PW --> DB
    CW --> DB
  end
```

## Repository Layout

```text
.
├── datauploader/
│   ├── cmd/podledger/         # Entry point
│   ├── pkg/watchers/          # K8s informers: nodes/pods/pvs/pvcs/lbs
│   ├── pkg/metrics/           # metrics-server / Prometheus providers
│   ├── pkg/snapshot/          # Snapshot manager + retries
│   ├── pkg/uploader/          # Azure/GCP/AWS/local uploaders
│   └── deploy/                # Helm chart for uploader
└── ingester/
    ├── cmd/ingester/          # Entry point
    ├── pkg/ingest/            # Cloud watchers + event processor
    ├── pkg/pricing/           # Provider pricing sync workers
    ├── pkg/snapshot/          # Periodic cost snapshot generation
    ├── pkg/storage/           # DB access + batch upserts
    ├── scripts/init.sql       # Schema + hypertable setup
    └── deploy/                # Helm chart for ingester + DB
```

## Data Contract Between Services

The uploader writes JSON objects in this path format:

```text
tenant-id/cluster-name/costmetadata/<unix-epoch>/nodes.json
tenant-id/cluster-name/costmetadata/<unix-epoch>/pods.json
tenant-id/cluster-name/costmetadata/<unix-epoch>/pvs.json
tenant-id/cluster-name/costmetadata/<unix-epoch>/pvcs.json
tenant-id/cluster-name/costmetadata/<unix-epoch>/lbs.json
tenant-id/cluster-name/metrics/<unix-epoch>/nodes.json
tenant-id/cluster-name/metrics/<unix-epoch>/pods.json
```

The ingester parses these objects, updates registry tables, stores usage timeseries, and computes cost snapshots.

## Key Features

### Data Uploader

- Watches Nodes, Pods, PVs, PVCs, and LoadBalancer Services in near real-time.
- Supports metrics collection from Kubernetes Metrics API or Prometheus.
- Captures CPU, memory, and optional GPU usage windows.
- Runs startup reconciliation to rebuild state after restarts.
- Uploads snapshots to Azure Blob, GCS, S3, or local destination.

### Ingester

- Smart cloud polling with watermark-based incremental discovery.
- Idempotent processing keyed by timestamp + cluster + resource UID.
- Pricing catalog sync for Azure/GCP/AWS providers.
- Periodic cost snapshot generation for nodes, pods, PVs, and load balancers.
- Cleanup worker for aged metadata and retention management.

## Prerequisites

- Kubernetes 1.20+
- Helm 3+
- Docker
- Go:
  - uploader module targets Go 1.25
  - ingester module targets Go 1.24
- Cloud storage account/bucket/container for your provider

## Quick Start

### 1) Deploy Uploader

```bash
cd datauploader
helm upgrade --install podledger-uploader ./deploy \
  --set clusterName=my-cluster \
  --set tenantId=my-tenant \
  --set cloudProvider=azure \
  --set azure.storageAccountName=<account> \
  --set azure.containerName=<container>
```

For AWS or GCP, use `--set cloudProvider=aws|gcp` and corresponding values in `deploy/values.yaml`.

### 2) Deploy Ingester

```bash
cd ../ingester
helm upgrade --install podledger-ingester ./deploy \
  --set config.cloudProvider=azure \
  --set config.azure.storageAccountName=<account> \
  --set config.azure.containerName=<container>
```

By default, the ingester chart also deploys PostgreSQL. For an external DB, disable chart PostgreSQL and provide `DATABASE_URL` via secret values.

### 3) Verify Health

```bash
kubectl get pods -A | grep podledger
kubectl port-forward svc/podledger-ingester 8080:8080
curl http://localhost:8080/health
curl http://localhost:8080/status
```

## Common Configuration

### Uploader Environment

- `CLUSTER_NAME`
- `TENANT_ID`
- `CLOUD_PROVIDER` (`azure|gcp|aws|local`)
- `SNAPSHOT_INTERVAL`
- `METRICS_PROVIDER` (`metrics-server|prometheus`)
- `PROMETHEUS_URL` (required when metrics provider is Prometheus)

### Ingester Environment

- `DATABASE_URL`
- `CLEANUP_RETENTION_DAYS`
- `COST_SNAPSHOT_INTERVAL`
- `INDEXED_LABELS`
- `BOOTSTRAP_ENABLED`
- cloud-specific:
  - Azure: `AZURE_STORAGE_ACCOUNT_NAME`, `AZURE_CONTAINER_NAME`
  - AWS: `AWS_REGION`, `AWS_BUCKET_NAME`
  - GCP: `GCP_BUCKET_NAME`

## Local Development

### Uploader

```bash
cd datauploader
go mod tidy
go run ./cmd/podledger
```

### Ingester

```bash
cd ingester
go mod tidy
go run ./cmd/ingester
```

If running ingester locally, set `DATABASE_URL` to a reachable PostgreSQL instance.

## Security Notes

- Prefer workload identity / IRSA over static cloud credentials.
- Keep secrets in Kubernetes Secret objects (or external secret managers), not in plain values files.
- Restrict access to storage prefixes by tenant and cluster to avoid cross-tenant leakage.

## Operational Notes

- The uploader writes both metadata and usage snapshots by epoch windows.
- The ingester uses watermark tables to avoid full-bucket rescans.
- TimescaleDB extension is optional; schema falls back to standard PostgreSQL tables when unavailable.

## Existing Service Docs

- `datauploader/README.md`
- `datauploader/QUICKSTART.md`
- `datauploader/BUILD_VERIFICATION.md`
- `datauploader/DEPLOYMENT_VERIFICATION.md`

## License

Apache-2.0.
