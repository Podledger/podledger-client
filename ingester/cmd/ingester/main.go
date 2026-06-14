package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"strconv"

	"github.com/podledger/podledger-ingester/pkg/cleanup"
	"github.com/podledger/podledger-ingester/pkg/ingest"
	"github.com/podledger/podledger-ingester/pkg/pricing"
	"github.com/podledger/podledger-ingester/pkg/snapshot"
	"github.com/podledger/podledger-ingester/pkg/storage"
)

func main() {
	log.Println("Starting Podledger Ingester Service...")

	// Config
	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		// Default for local development
		dbURL = "postgres://postgres:password@localhost:5432/podledger?sslmode=disable"
	}

	retentionDays := 30
	if env := os.Getenv("CLEANUP_RETENTION_DAYS"); env != "" {
		if val, err := strconv.Atoi(env); err == nil {
			retentionDays = val
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Connect to DB
	log.Printf("Connecting to database...")
	db, err := storage.NewDB(ctx, dbURL)
	if err != nil {
		log.Fatalf("Failed to connect to database: %v", err)
	}
	defer db.Close()

	// Start Cleanup Worker
	cleanupWorker := cleanup.NewWorker(db, retentionDays)
	go cleanupWorker.Start(ctx)

	// Init Schema
	// Note: In production this should be a separate migration step
	if err := db.InitSchema(ctx, "./scripts/init.sql"); err != nil {
		log.Printf("Warning: Failed to init schema (might already exist): %v", err)
	}

	// Bootstrap: Create default tenant and cluster if enabled
	if os.Getenv("BOOTSTRAP_ENABLED") == "true" {
		defaultTenant := os.Getenv("BOOTSTRAP_DEFAULT_TENANT")
		defaultCluster := os.Getenv("BOOTSTRAP_DEFAULT_CLUSTER")
		defaultProvider := os.Getenv("BOOTSTRAP_DEFAULT_PROVIDER")
		defaultRegion := os.Getenv("BOOTSTRAP_DEFAULT_REGION")

		if defaultTenant == "" {
			defaultTenant = "default-tenant"
		}
		if defaultCluster == "" {
			defaultCluster = "default-cluster"
		}
		if defaultProvider == "" {
			defaultProvider = "azure"
		}
		if defaultRegion == "" {
			defaultRegion = "westus2"
		}

		log.Printf("Bootstrap: Creating default tenant '%s' and cluster '%s'...", defaultTenant, defaultCluster)
		clusterID, err := db.RegisterCluster(ctx, defaultTenant, defaultCluster, defaultProvider, defaultRegion, time.Now())
		if err != nil {
			log.Printf("Warning: Failed to bootstrap default tenant/cluster: %v", err)
		} else {
			log.Printf("Bootstrap: Successfully created/verified tenant and cluster (ID: %s)", clusterID)
		}
	}

	// Cloud Watcher & Processor
	eventCh := make(chan ingest.FileEvent, 100)

	// Initialize Watcher based on Env
	var downloader ingest.Downloader
	var watcherStartFunc func(context.Context, chan<- ingest.FileEvent) error

	if bucket := os.Getenv("AWS_BUCKET_NAME"); bucket != "" {
		region := os.Getenv("AWS_REGION")
		w, err := ingest.NewS3Watcher(ctx, bucket, region, db)
		if err != nil {
			log.Fatalf("Failed to create S3 watcher: %v", err)
		}
		downloader = w
		watcherStartFunc = w.Start
		log.Printf("Initialized AWS S3 Smart Watcher for bucket: %s", bucket)

	} else if container := os.Getenv("AZURE_CONTAINER_NAME"); container != "" {
		accountName := os.Getenv("AZURE_STORAGE_ACCOUNT_NAME")

		w, err := ingest.NewAzureWatcher(accountName, container, db)
		if err != nil {
			log.Fatalf("Failed to create Azure watcher: %v", err)
		}
		downloader = w
		watcherStartFunc = w.Start
		log.Printf("Initialized Azure Smart Watcher for container: %s", container)

	} else if bucket := os.Getenv("GCP_BUCKET_NAME"); bucket != "" {
		w, err := ingest.NewGCPWatcher(ctx, bucket, db)
		if err != nil {
			log.Fatalf("Failed to create GCP watcher: %v", err)
		}
		downloader = w
		watcherStartFunc = w.Start
		log.Printf("Initialized GCP Smart Watcher for bucket: %s", bucket)

	} else {
		log.Println("WARNING: No Cloud Bucket configured (AWS_BUCKET_NAME / AZURE_CONTAINER_NAME / GCP_BUCKET_NAME). Watcher disabled.")
		// For local dev, maybe we want a file watcher?
		// For now, proceed. Processor will panic if nil downloader used.
	}

	if watcherStartFunc != nil {
		go func() {
			if err := watcherStartFunc(ctx, eventCh); err != nil {
				log.Printf("Cloud Watcher stopped: %v", err)
			}
		}()
	}

	// Pricing Worker
	// We init all providers, they might self-disable if credentials missing
	// (Actually our AWS impl returns err on NewAWS if strict, but we can make it lax or just log error)
	var pricingProviders []pricing.Provider

	// Azure
	pricingProviders = append(pricingProviders, pricing.NewAzure())

	// GCP (Stub/Real)
	pricingProviders = append(pricingProviders, pricing.NewGCP())

	// AWS (Requires Credentials in Env)
	// We assume if region is set, we want AWS
	if os.Getenv("AWS_REGION") != "" {
		if awsP, err := pricing.NewAWS(ctx, "us-east-1"); err == nil {
			pricingProviders = append(pricingProviders, awsP)
		} else {
			log.Printf("Warning: AWS Pricing Provider failed to init: %v", err)
		}
	}

	pw := pricing.NewWorker(db, pricingProviders...)
	go pw.Start(ctx)

	// Create & Start Processor
	if downloader != nil {
		processor := ingest.NewProcessor(db, downloader, pw)
		go processor.Start(ctx, eventCh)
	} else {
		log.Println("Processor not started (no downloader)")
	}

	// Cost Snapshot Worker - generates hourly cost snapshots for PVs and LBs
	// even when no new costmetadata files arrive
	costInterval := 1 * time.Hour
	if env := os.Getenv("COST_SNAPSHOT_INTERVAL"); env != "" {
		if val, err := time.ParseDuration(env); err == nil {
			costInterval = val
		}
	}
	costWorker := snapshot.NewCostSnapshotWorker(db.Pool, costInterval)
	go costWorker.Start(ctx)

	// Start Health Check Server
	healthMux := http.NewServeMux()

	// Basic Liveness Probe
	healthMux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
	})

	// Detailed Status/Readiness Probe
	healthMux.HandleFunc("/status", func(w http.ResponseWriter, r *http.Request) {
		status := map[string]interface{}{}

		// DB Check
		if err := db.Pool.Ping(r.Context()); err != nil {
			status["database"] = fmt.Sprintf("failed: %v", err)
			w.WriteHeader(http.StatusServiceUnavailable)
		} else {
			status["database"] = "connected"
		}

		// Storage Check
		if downloader != nil {
			if err := downloader.Ping(r.Context()); err != nil {
				status["storage"] = fmt.Sprintf("failed: %v", err)
				// Don't fail the whole pod if storage is flaky?
				// Maybe we do for initial onboarding check.
				w.WriteHeader(http.StatusServiceUnavailable)
			} else {
				status["storage"] = "connected"
			}
		} else {
			status["storage"] = "disabled"
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(status)
	})

	go func() {
		log.Println("Health check running on :8080")
		if err := http.ListenAndServe(":8080", healthMux); err != nil {
			log.Fatalf("HTTP server failed: %v", err)
		}
	}()

	// Graceful Shutdown
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	log.Println("Shutting down...")
}
