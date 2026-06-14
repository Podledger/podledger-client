# Podledger - Kubernetes Cost Metadata Collector

Podledger is a Kubernetes client that watches cluster resources (nodes, pods, PVs, PVCs, load balancers), aggregates cost-relevant metadata, and periodically uploads snapshots to cloud storage for pod-level cost analysis and visibility.

## Features

- **Real-time Resource Watching**: Monitors nodes, pods, PVs, PVCs, and LoadBalancer services using Kubernetes informers
- **Cost Metadata Collection**: Extracts instance types, zones, resource requests, storage tiers, and more
- **Metrics Collection**: Collects dynamic CPU, Memory, and GPU usage metrics (Avg & Max)
- **Pluggable Metrics Providers**: Supports both Kubernetes Metrics Server and Prometheus
- **Multi-Cloud Support**: Works with Azure, GCP, and AWS clusters with cloud-specific metadata extraction
- **Periodic Snapshots**: Takes snapshots every 5 minutes (configurable) and uploads to cloud storage
- **Deletion Tracking**: Tracks resource deletion timestamps before cleanup
- **Startup Reconciliation**: Rebuilds state from cluster on startup for consistency
- **Retry Logic**: Automatically retries failed uploads with exponential backoff
- **GPU Support**: Detects GPU requests (MIG profiles) and usage metrics (via Prometheus)

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                     Kubernetes Cluster                       │
│  ┌──────┐  ┌──────┐  ┌──────┐  ┌──────┐  ┌──────┐         │
│  │Nodes │  │ Pods │  │  PVs │  │ PVCs │  │  LBs │         │
│  └──┬───┘  └──┬───┘  └──┬───┘  └──┬───┘  └──┬───┘         │
│     │         │         │         │         │               │
│     └─────────┴─────────┴─────────┴─────────┘               │
│                         │                                    │
│              ┌──────────▼──────────┐   ┌───────────────┐    │
│              │  Podledger Client   │   │  Metrics API  │    │
│              │  ┌───────────────┐  │   │ (K8s / Prom)  │    │
│              │  │   Watchers    │◄─┼───┤               │    │
│              │  └───────┬───────┘  │   └───────────────┘    │
│              │  ┌───────▼───────┐  │                        │
│              │  │ Local Storage │  │                        │
│              │  │  (PVC-backed) │  │                        │
│              │  └───────┬───────┘  │                        │
│              │  ┌───────▼───────┐  │                        │
│              │  │   Snapshot    │  │                        │
│              │  │    Manager    │  │                        │
│              │  └───────┬───────┘  │                        │
│              └──────────┼──────────┘                        │
└─────────────────────────┼───────────────────────────────────┘
                          │
                          ▼
              ┌───────────────────────┐
              │   Cloud Storage       │
              │  Azure / GCP / AWS    │
              │                       │
              │  $cluster/costmetadata│
              │    /$epoch/*.json     │
              │                       │
              │  $cluster/metrics     │
              │    /$epoch/*.json     │
              └───────────────────────┘
```

## Data Structure

Files are organized into **Metadata** (cluster configuration) and **Metrics** (resource usage).

### Metadata (`costmetadata/$epoch/`)
Uploaded only when changes are detected (differential sync).
- **nodes.json**: Node metadata (instance type, zone, capacity, spot status)
- **pods.json**: Pod resource requests, volumes, owners, labels
- **pvs.json**: PV capacity, disk type, IOPS, throughput
- **pvcs.json**: PVC status and namespace
- **lbs.json**: LoadBalancer SKU and public/private status

### Metrics (`metrics/$epoch/`)
Uploaded every snapshot interval (default: 5m).
- **pods.json**: Dynamic usage stats for Pods (CPU Avg/Max, Mem Avg/Max, GPU Avg/Max)
- **nodes.json**: Dynamic usage stats for Nodes (CPU Avg/Max, Mem Avg/Max, GPU Avg/Max)

## Installation

### Prerequisites

- Kubernetes cluster (1.20+)
- Helm 3.x
- Go 1.25 (for building from source)
- Docker (for building container image)

### Building the Docker Image

```bash
cd /Users/rahul/Desktop/code/podledger
docker build -t podledger:latest .
```

### Deploying with Helm

#### Local Mode (No Cloud Upload)

```bash
helm install podledger ./deployments/helm/podledger \
  --set clusterName=my-cluster \
  --set cloudProvider=local
```

#### Metrics Configuration

Podledger supports two modes for metrics collection:

**1. K8s Metrics Server (Default)**
Simple CPU/Memory collection.
```bash
helm install podledger ./deployments/helm/podledger \
  --set metrics.provider=metrics-server
```

**2. Prometheus (Recommended for GPU)**
Advanced collection including GPU metrics (`DCGM_FI_DEV_GPU_UTIL`).
```bash
helm install podledger ./deployments/helm/podledger \
  --set metrics.provider=prometheus \
  --set metrics.prometheus.url="http://prometheus-server.monitoring.svc:9090" \
  --set metrics.sampleInterval=30s
```

#### Azure Blob Storage

**Option 1: Workload Identity (Recommended)**

```bash
helm install podledger ./deployments/helm/podledger \
  --set clusterName=my-cluster \
  --set cloudProvider=azure \
  --set azure.storageAccountName=myaccount \
  --set azure.containerName=costdata \
  --set serviceAccount.annotations."azure\.workload\.identity/client-id"=your-client-id
```

**Option 2: Connection String (Fallback)**

```bash
helm install podledger ./deployments/helm/podledger \
  --set clusterName=my-cluster \
  --set cloudProvider=azure \
  --set azure.storageConnectionString="DefaultEndpointsProtocol=https;..." \
  --set azure.containerName=costdata
```

#### Google Cloud Storage

**Option 1: Workload Identity (Recommended)**

Ensure your Kubernetes ServiceAccount is annotated with the Google Service Account email.

```bash
helm install podledger ./deployments/helm/podledger \
  --set clusterName=my-cluster \
  --set cloudProvider=gcp \
  --set gcp.bucketName=my-cost-bucket \
  --set serviceAccount.annotations."iam\.gke\.io/gcp-service-account"=my-sa@my-project.iam.gserviceaccount.com
```

**Option 2: Service Account Key (Legacy)**

```bash
kubectl create secret generic podledger-gcp \
  --from-file=key.json=/path/to/service-account-key.json

helm install podledger ./deployments/helm/podledger \
  --set clusterName=my-cluster \
  --set cloudProvider=gcp \
  --set gcp.bucketName=my-cost-bucket
```

#### AWS S3

**Option 1: IRSA (IAM Roles for Service Accounts) (Recommended)**

Ensure your Kubernetes ServiceAccount is annotated with the AWS IAM Role ARN.

```bash
helm install podledger ./deployments/helm/podledger \
  --set clusterName=my-cluster \
  --set cloudProvider=aws \
  --set aws.bucketName=my-cost-bucket \
  --set aws.region=us-east-1 \
  --set serviceAccount.annotations."eks\.amazonaws\.com/role-arn"=arn:aws:iam::123456789012:role/my-role
```

**Option 2: Static Credentials (Legacy)**

Use `extraEnv` to inject standard AWS environment variables.

```bash
helm install podledger ./deployments/helm/podledger \
  --set clusterName=my-cluster \
  --set cloudProvider=aws \
  --set aws.bucketName=my-cost-bucket \
  --set aws.region=us-east-1 \
  --set extraEnv[0].name=AWS_ACCESS_KEY_ID \
  --set extraEnv[0].value=YOUR_ACCESS_KEY \
  --set extraEnv[1].name=AWS_SECRET_ACCESS_KEY \
  --set extraEnv[1].value=YOUR_SECRET_KEY
```

## Configuration

Key configuration options in `values.yaml`:

| Parameter | Description | Default |
|-----------|-------------|---------|
| `clusterName` | Cluster identifier for cloud storage path | `default-cluster` |
| `cloudProvider` | Cloud provider: `azure`, `gcp`, `aws`, or `local` | `local` |
| `snapshotInterval` | Snapshot upload frequency | `5m` |
| `metrics.enabled` | Enable metrics collection | `true` |
| `metrics.provider` | Provider: `metrics-server` or `prometheus` | `metrics-server` |
| `metrics.sampleInterval` | Internal sampling frequency for Max calculation | `1m` |
| `metrics.prometheus.url` | URL of Prometheus server (if provider is prometheus) | `""` |
| `persistence.size` | PVC size for local storage | `10Gi` |

## Cloud Storage Path Structure

Files are uploaded to:
```
$CLUSTER_NAME/costmetadata/$EPOCH/$FILENAME
$CLUSTER_NAME/metrics/$EPOCH/$FILENAME
```

Example:
```
production-cluster/costmetadata/1705305600/nodes.json  (Static/Config)
production-cluster/metrics/1705305600/nodes.json       (Dynamic Usage)
production-cluster/metrics/1705305600/pods.json        (Dynamic Usage)
```

Where `$EPOCH` is the Unix timestamp of the 5-minute window start (UTC).

## Development

### Project Structure

```
podledger/
├── cmd/podledger/          # Main application
├── pkg/
│   ├── models/             # Data structures
│   ├── watchers/           # Kubernetes resource watchers
│   ├── metrics/            # Metrics collection (K8s/Prom)
│   ├── storage/            # Local PVC storage
│   ├── uploader/           # Cloud storage uploaders
│   ├── reconciler/         # Startup reconciliation
│   └── snapshot/           # Snapshot manager
├── deployments/helm/       # Helm chart
└── Dockerfile
```

### Running Locally

```bash
# Set KUBECONFIG
export KUBECONFIG=~/.kube/config

# Run in local mode
go run cmd/podledger/main.go
```

### Testing with Minikube

```bash
# Start Minikube
minikube start

# Build and load image
docker build -t podledger:latest .
minikube image load podledger:latest

# Deploy with Prometheus enabled
helm install podledger ./deployments/helm/podledger \
  --set image.pullPolicy=Never \
  --set clusterName=minikube-test \
  --set metrics.provider=prometheus \
  --set metrics.prometheus.url=http://prometheus-server:9090

# Check logs
kubectl logs -l app.kubernetes.io/name=podledger -f

# Verify data collection
kubectl exec -it deployment/podledger -- ls -la /data
```

## Monitoring

Check pod logs for snapshot activity:

```bash
kubectl logs -l app.kubernetes.io/name=podledger -f
```

Expected log output:
```
Starting Podledger Kubernetes Client...
Starting K8s Metrics Provider sampling loop...
Taking snapshot for epoch: 1705305600
Successfully uploaded metadata/nodes.json for epoch 1705305600
Successfully uploaded metrics for epoch 1705305600 (45 pods)
Successfully uploaded node metrics for epoch 1705305600 (3 nodes)
```

## Troubleshooting

### Failed Uploads

Failed uploads are tracked in `/data/failed/failed_uploads.json` and automatically retried every minute (up to 10 attempts).

### Missing Data

Run reconciliation manually by restarting the pod:
```bash
kubectl rollout restart deployment/podledger
```

### RBAC Issues

Ensure the ServiceAccount has ClusterRole permissions:
```bash
kubectl describe clusterrole podledger
```

## License

MIT License
