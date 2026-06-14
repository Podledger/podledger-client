# Build stage
FROM golang:1.25-alpine AS builder

# Install build dependencies
RUN apk add --no-cache git ca-certificates

WORKDIR /build

# Copy go mod files
COPY go.mod go.sum ./

# Download dependencies
RUN go mod download

# Copy source code
COPY . .

# Build the application
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -ldflags="-w -s" -o podledger ./cmd/podledger

# Final stage
FROM alpine:latest

# Install ca-certificates for HTTPS
RUN apk --no-cache add ca-certificates tzdata

# Create non-root user
RUN addgroup -g 1000 podledger && \
    adduser -D -u 1000 -G podledger podledger

# Create data directory
RUN mkdir -p /data && chown podledger:podledger /data

WORKDIR /app

# Copy binary from builder
COPY --from=builder /build/podledger .

# Change ownership
RUN chown podledger:podledger /app/podledger

# Switch to non-root user
USER podledger

# Set default environment variables
ENV DATA_DIR=/data \
    CLUSTER_NAME=default-cluster \
    CLOUD_PROVIDER=local \
    SNAPSHOT_INTERVAL=5m

# Run the application
ENTRYPOINT ["/app/podledger"]
