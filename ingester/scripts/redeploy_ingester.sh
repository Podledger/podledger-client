#!/bin/bash
set -e

# Configuration
IMAGE_NAME="patidar93/podledger-ingester"
TAG="v52"
HELM_RELEASE="ingester"
CHART_DIR="./deploy"
VALUES_FILE="./deploy/values_gcp.yaml"

echo "=== Building and Deploying Ingester (${TAG}) ==="

# 1. Build and Push (Multi-arch compatible)
echo "Building and Pushing Docker Image (linux/amd64)..."
docker buildx build --platform linux/amd64 --provenance=false -t ${IMAGE_NAME}:${TAG} --push .

# 3. Deploy
echo "Upgrading Helm Release..."
helm upgrade --install ${HELM_RELEASE} ${CHART_DIR} -f ${VALUES_FILE}

# 4. Restart (Force Restart if image tag was same, just case)
echo "Restarting Pod..."
kubectl rollout restart deployment ingester-podledger-ingester

echo "=== Deployment Complete ==="
echo "Check logs with: kubectl logs -l app.kubernetes.io/name=podledger-ingester -f"
