#!/bin/bash
# Test script for Podledger with Minikube

set -e

echo "=== Podledger Minikube Test Script ==="

# Check if minikube is running
if ! minikube status &>/dev/null; then
    echo "Starting Minikube..."
    minikube start
else
    echo "Minikube is already running"
fi

# Build Docker image
echo "Building Docker image..."
docker build -t podledger:latest .

# Load image into Minikube
echo "Loading image into Minikube..."
minikube image load podledger:latest

# Deploy with Helm
echo "Deploying with Helm..."
helm upgrade --install podledger ./deploy \
  --set image.pullPolicy=Never \
  --set clusterName=minikube-test \
  --set cloudProvider=local \
  --wait

# Wait for pod to be ready
echo "Waiting for pod to be ready..."
kubectl wait --for=condition=ready pod -l app.kubernetes.io/name=podledger --timeout=60s

# Show pod status
echo ""
echo "=== Pod Status ==="
kubectl get pods -l app.kubernetes.io/name=podledger

# Show logs
echo ""
echo "=== Recent Logs ==="
kubectl logs -l app.kubernetes.io/name=podledger --tail=50

# Get pod name
POD_NAME=$(kubectl get pods -l app.kubernetes.io/name=podledger -o jsonpath='{.items[0].metadata.name}')

echo ""
echo "=== Data Files ==="
kubectl exec $POD_NAME -- ls -lah /data

echo ""
echo "=== Deployment Complete ==="
echo "To view logs: kubectl logs -l app.kubernetes.io/name=podledger -f"
echo "To check data: kubectl exec $POD_NAME -- cat /data/nodes.json"
echo "To uninstall: helm uninstall podledger"
