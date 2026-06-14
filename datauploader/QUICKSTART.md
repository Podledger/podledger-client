# Podledger - Kubernetes Cost Metadata Collector

A comprehensive Kubernetes client that collects and aggregates cost-relevant metadata from cluster resources for pod-level cost analysis.

## Quick Start

### 1. Set Workspace
```bash
# Set the podledger directory as your workspace in your IDE/editor
cd /Users/rahul/Desktop/code/podledger
```

### 2. Build the Application
```bash
chmod +x build.sh
./build.sh
```

This will:
- Download all Go dependencies
- Build the binary to `bin/podledger`

### 3. Test with Minikube
```bash
chmod +x test-minikube.sh
./test-minikube.sh
```

This will:
- Start Minikube (if not running)
- Build the Docker image
- Deploy using Helm
- Show pod status and logs
- Display collected data files

## Project Structure

```
podledger/
├── cmd/podledger/          # Main application entry point
├── pkg/
│   ├── models/             # Data structures (Node, Pod, PV, PVC, LB)
│   ├── watchers/           # Kubernetes resource watchers
│   ├── storage/            # Local PVC-backed storage
│   ├── uploader/           # Cloud storage uploaders (Azure/GCP/AWS)
│   ├── reconciler/         # Startup reconciliation
│   └── snapshot/           # Snapshot manager with retry logic
├── deployments/helm/       # Helm chart
├── Dockerfile              # Multi-stage Docker build
├── build.sh                # Build script
├── test-minikube.sh        # Minikube test script
└── README.md               # This file
```

## Features Implemented

✅ **Kubernetes Watchers** - Real-time monitoring of nodes, pods, PVs, PVCs, and LoadBalancers  
✅ **Cost Metadata Extraction** - Instance types, zones, resource requests, storage tiers, GPU info  
✅ **Multi-Cloud Support** - Azure, GCP, and AWS with provider-specific metadata  
✅ **Periodic Snapshots** - 5-minute intervals (configurable) with UTC epoch timestamps  
✅ **Deletion Tracking** - Tracks deletion_time before cleanup  
✅ **Startup Reconciliation** - Rebuilds state from cluster on pod restart  
✅ **Retry Logic** - Automatic retry for failed uploads (up to 10 attempts)  
✅ **PVC-backed Storage** - Thread-safe local storage with JSON persistence  
✅ **Helm Deployment** - Complete chart with RBAC, PVC, and multi-cloud config  
✅ **Docker Image** - Multi-stage build with Go 1.25 and Alpine  

## Configuration

Edit `deployments/helm/podledger/values.yaml` or use `--set` flags:

```bash
# Local mode (no cloud upload)
helm install podledger ./deployments/helm/podledger \
  --set clusterName=my-cluster \
  --set cloudProvider=local

# Azure Blob Storage
helm install podledger ./deployments/helm/podledger \
  --set clusterName=my-cluster \
  --set cloudProvider=azure \
  --set azure.containerName=costdata

# GCP Cloud Storage
helm install podledger ./deployments/helm/podledger \
  --set clusterName=my-cluster \
  --set cloudProvider=gcp \
  --set gcp.bucketName=my-bucket

# AWS S3
helm install podledger ./deployments/helm/podledger \
  --set clusterName=my-cluster \
  --set cloudProvider=aws \
  --set aws.bucketName=my-bucket
```

## Cloud Storage Path Structure

Files are uploaded to:
```
$CLUSTER_NAME/costmetadata/$EPOCH/$FILENAME
```

Example:
```
production-cluster/costmetadata/1705305600/nodes.json
production-cluster/costmetadata/1705305600/pods.json
production-cluster/costmetadata/1705305600/pvs.json
production-cluster/costmetadata/1705305600/pvcs.json
production-cluster/costmetadata/1705305600/lbs.json
```

## Data Schemas

### nodes.json
- UID, name, creation/deletion times
- Provider ID, instance type, node family
- Zone, region, OS
- CPU/memory capacity and allocatable
- Spot instance detection
- Storage tier and size

### pods.json
- UID, name, creation/deletion times
- CPU/memory requests
- Namespace, node name
- Volume names (PVC references)
- Owner (deployment/statefulset/etc)
- Labels
- GPU requests and MIG profiles

### pvs.json
- UID, name, creation/deletion times
- Capacity, provisioner, disk type
- IOPS, throughput
- Claim PVC UID and namespace
- Redundancy type (zonal/regional)
- Status

### pvcs.json
- UID, name, creation/deletion times
- Namespace, status

### lbs.json
- UID, SKU, name
- Creation/deletion times
- Namespace
- Public/private classification

## Monitoring

```bash
# View logs
kubectl logs -l app.kubernetes.io/name=podledger -f

# Check data files
POD=$(kubectl get pods -l app.kubernetes.io/name=podledger -o jsonpath='{.items[0].metadata.name}')
kubectl exec $POD -- ls -la /data
kubectl exec $POD -- cat /data/nodes.json | jq .

# Check failed uploads
kubectl exec $POD -- cat /data/failed/failed_uploads.json
```

## Troubleshooting

### Dependencies not downloading
```bash
cd /Users/rahul/Desktop/code/podledger
go mod tidy
go mod download
```

### Docker build fails
Ensure Go 1.25 is installed and Docker is running

### Minikube issues
```bash
minikube delete
minikube start
```

### RBAC errors
Check ClusterRole permissions:
```bash
kubectl describe clusterrole podledger-podledger
```

## Development

### Run locally (without Docker)
```bash
export KUBECONFIG=~/.kube/config
export DATA_DIR=./data
export CLUSTER_NAME=local-test
export CLOUD_PROVIDER=local

go run cmd/podledger/main.go
```

### Build binary
```bash
./build.sh
./bin/podledger
```

## Next Steps

1. **Set workspace**: Open `/Users/rahul/Desktop/code/podledger` in your IDE
2. **Download dependencies**: Run `./build.sh`
3. **Test locally**: Run `./test-minikube.sh`
4. **Configure cloud storage**: Add secrets for Azure/GCP/AWS
5. **Deploy to production**: Use Helm with your cluster

## License

MIT
