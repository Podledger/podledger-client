# Build Stage
FROM golang:1.24-alpine AS builder

WORKDIR /app

# Download dependencies
COPY go.mod go.sum ./
RUN go mod download

# Copy source
COPY . .

# Build binary
# CGO_ENABLED=0 for static binary, easier portability even on Alpine
RUN CGO_ENABLED=0 GOOS=linux go build -o ingester ./cmd/ingester

# Runtime Stage
FROM alpine:latest

WORKDIR /app

# Install CA certificates for Cloud API access and SSL
RUN apk --no-cache add ca-certificates

# Copy binary from builder
COPY --from=builder /app/ingester .

# Copy SQL scripts (needed for InitSchema)
COPY --from=builder /app/scripts/ ./scripts/

# Create non-root user for security (optional but recommended even on Alpine)
RUN addgroup -S podledger && adduser -S podledger -G podledger
USER podledger

# Run
CMD ["./ingester"]
