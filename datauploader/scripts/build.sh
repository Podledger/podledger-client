#!/bin/bash
# Build script for Podledger

set -e

echo "=== Podledger Build Script ==="

# Navigate to project directory
cd "$(dirname "$0")"

echo "1. Downloading Go dependencies..."
go mod tidy

echo "2. Running go mod download..."
go mod download

echo "3. Building the application..."
go build -o bin/podledger ./cmd/podledger

echo "4. Build complete! Binary available at: bin/podledger"
echo ""
echo "To build Docker image, run:"
echo "  docker build -t podledger:latest ."
