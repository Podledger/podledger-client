package pricing

import (
	"context"
	"fmt"
	"log"
	"strings"

	"github.com/podledger/podledger-ingester/pkg/storage"
	"google.golang.org/api/cloudbilling/v1"
)

// GCP implementation using Cloud Billing API
type GCP struct {
	service *cloudbilling.APIService
}

func NewGCP() *GCP {
	ctx := context.Background()
	svc, err := cloudbilling.NewService(ctx)
	if err != nil {
		log.Printf("Warning: Failed to create GCP CloudBilling client (pricing will be limited): %v", err)
		return &GCP{}
	}
	return &GCP{service: svc}
}

func (g *GCP) Name() string { return "gcp" }

func (g *GCP) Fetch(ctx context.Context, regions []string) ([]storage.PricingRow, error) {
	if g.service == nil {
		return nil, fmt.Errorf("gcp billing service not initialized")
	}

	const computeServiceID = "6F81-5844-456A" // Compute Engine

	// We need to fetch SKUs for each requested region
	// Since the API doesn't support server-side region filtering well, we fetch and filter.
	// Optimization: Fetch all SKUs once and filter in memory if multiple regions requested?
	// The API is paginated.

	skusCall := g.service.Services.Skus.List(fmt.Sprintf("services/%s", computeServiceID))
	// We can't filter by region in the API call efficiently for 'serviceRegions'.
	// We just iterate.

	var allRows []storage.PricingRow

	// Data structures to hold Unit Prices found
	// Map: Family -> Lifecycle -> ResourceType (CPU/RAM) -> Price
	unitPrices := make(map[string]map[string]map[string]float64)

	// Helper to set unit price
	setPrice := func(family, lifecycle, resource string, price float64) {
		if _, ok := unitPrices[family]; !ok {
			unitPrices[family] = make(map[string]map[string]float64)
		}
		if _, ok := unitPrices[family][lifecycle]; !ok {
			unitPrices[family][lifecycle] = make(map[string]float64)
		}
		// Prefer lower price (if duplicates)? or generic?
		// Usually we want the specific one.
		unitPrices[family][lifecycle][resource] = price
	}

	regionSet := make(map[string]bool)
	for _, r := range regions {
		regionSet[r] = true
	}

	log.Printf("Fetching GCP Pricing for regions: %v (This may take a moment)", regions)

	err := skusCall.Pages(ctx, func(resp *cloudbilling.ListSkusResponse) error {
		for _, sku := range resp.Skus {
			// Filter by Category
			if sku.Category.ResourceFamily != "Compute" && sku.Category.ResourceFamily != "Storage" {
				continue
			}

			// Filter by Region
			matchedRegion := ""
			for _, r := range sku.ServiceRegions {
				if regionSet[r] {
					matchedRegion = r
					break
				}
			}
			if matchedRegion == "" {
				continue
			}

			// Parse Pricing Info
			if len(sku.PricingInfo) == 0 || len(sku.PricingInfo[0].PricingExpression.TieredRates) == 0 {
				continue
			}
			// Base unit price (nanos to unit)
			// Iterate tiered rates to find first non-zero price (skip free tier)
			var price float64
			for _, rate := range sku.PricingInfo[0].PricingExpression.TieredRates {
				p := float64(rate.UnitPrice.Units) + float64(rate.UnitPrice.Nanos)*1e-9
				if p > 0 {
					price = p
					break
				}
			}

			// Note: Pricing API usually returns price per "GiBy.mo" (Monthly).
			// The cost_snapshot_worker.go expects Monthly price for Storage resources
			// and handles the /730 conversion itself. So we do NOT divide here.

			// Determine Lifecycle
			lifecycle := "on-demand"
			if strings.Contains(strings.ToLower(sku.Description), "preemptible") ||
				strings.Contains(strings.ToLower(sku.Description), "spot") {
				lifecycle = "spot"
			}

			// Handle Storage (Disks)
			if sku.Category.ResourceFamily == "Storage" {
				desc := strings.ToLower(sku.Description)

				// Map to disk types
				// Common descriptions: "Storage PD Capacity", "SSD backed PD Capacity", "Balanced PD Capacity"
				if strings.Contains(desc, "pd standard") || strings.Contains(desc, "standard pd") || strings.Contains(desc, "storage pd capacity") {
					allRows = append(allRows, makeRow(matchedRegion, "pd-standard", "storage", lifecycle, price))
				} else if strings.Contains(desc, "pd ssd") || strings.Contains(desc, "ssd backed pd") {
					allRows = append(allRows, makeRow(matchedRegion, "pd-ssd", "storage", lifecycle, price))
				} else if strings.Contains(desc, "balanced pd") {
					allRows = append(allRows, makeRow(matchedRegion, "pd-balanced", "storage", lifecycle, price))
				}
				continue
			}

			// Handle Compute (CPU/RAM)
			desc := strings.ToLower(sku.Description)

			// Detect Family
			family := "general" // N1
			if strings.Contains(desc, "n2d amd") {
				family = "n2d"
			} else if strings.Contains(desc, "e2 instance") {
				family = "e2"
			} else if strings.Contains(desc, "n2 instance") {
				family = "n2"
			} else if strings.Contains(desc, "c2 instance") {
				family = "c2"
			} else if strings.Contains(desc, "t2d amd") {
				family = "t2d"
			}

			// Detect Resource
			if strings.Contains(desc, " core") {
				setPrice(family, lifecycle, "cpu", price)
			} else if strings.Contains(desc, " ram") {
				setPrice(family, lifecycle, "ram", price)
			} else if strings.Contains(desc, "gpu") || strings.Contains(desc, "nvidia") || strings.Contains(desc, "tesla") {
				// GPU Pricing: "Nvidia Tesla T4 GPU", "NVIDIA V100 GPU", etc.
				gpuType := detectGPUType(desc)
				if gpuType != "" {
					// Add to pricing rows for each region
					for _, r := range regions {
						allRows = append(allRows, storage.PricingRow{
							Provider:  "gcp",
							Region:    r,
							SKUName:   gpuType,
							SKUType:   "gpu",
							UnitType:  "hour",
							Lifecycle: lifecycle,
							OS:        "linux",
							UnitPrice: price,
							Currency:  "USD",
						})
					}
				}
			}

			// Special Static Types (Micro/Small/Medium) - mostly E2/N1
			// E.g. "E2 Micro Instance Core" is not thing, it's bundled usually?
			// Actually E2 is resource based but billing SKUs might be distinct.
			// For simplicity we focus on Resource Based composition.
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("failed to list GCP SKUs: %w", err)
	}

	// Synthesize Machine Types
	// Iterate through common families and sizes to generate bundles
	// 1. Standard (N1) - assume 'general'
	// 2. N2, N2D, E2, C2, T2D

	// Helper to generate rows for a family
	genTypes := func(famName, dbFamName string, standardMemPerCore float64) {
		for lifecycle, resources := range unitPrices[famName] {
			cpuPrice := resources["cpu"]
			ramPrice := resources["ram"]
			if cpuPrice == 0 || ramPrice == 0 {
				continue
			}

			// Helper to add a specific type
			addType := func(name string, cores float64, ramGB float64) {
				total := (cores * cpuPrice) + (ramGB * ramPrice)
				for _, r := range regions {
					allRows = append(allRows, makeRow(r, name, "compute", lifecycle, total))
				}
			}

			// Standard Sizes: 2, 4, 8, 16, 32...
			for _, cores := range []float64{2, 4, 8, 16, 32, 48, 64} {
				// Standard
				addType(fmt.Sprintf("%s-standard-%g", dbFamName, cores), cores, cores*standardMemPerCore)
				// HighMem
				addType(fmt.Sprintf("%s-highmem-%g", dbFamName, cores), cores, cores*standardMemPerCore*2) // usually double
				// HighCPU
				addType(fmt.Sprintf("%s-highcpu-%g", dbFamName, cores), cores, cores*standardMemPerCore/4) // roughly
			}
		}
	}

	// N2D (Standard=4GB/core)
	genTypes("n2d", "n2d", 4)

	// N2 (Standard=4GB/core)
	genTypes("n2", "n2", 4)

	// E2 (Standard=4GB/core)
	// E2 also has micro/small/medium shared core.
	// For shared core, pricing is usually separate SKU "Micro Instance".
	// We might miss e2-medium if strict. But "E2 Instance Core" often covers it effectively for cost models.
	genTypes("e2", "e2", 4)

	// General (N1)
	genTypes("general", "n1", 3.75)

	// Add Component Pricing (for fallback/custom machine types)
	for famName, lifecycleMap := range unitPrices {
		for lifecycle, resources := range lifecycleMap {
			cpuPrice := resources["cpu"]
			ramPrice := resources["ram"]
			for _, region := range regions {
				if cpuPrice > 0 {
					allRows = append(allRows, storage.PricingRow{
						Provider:  "gcp",
						Region:    region,
						SKUName:   famName + "-cpu",
						SKUType:   "cpu",
						UnitType:  "hour",
						Lifecycle: lifecycle,
						OS:        "linux",
						UnitPrice: cpuPrice,
						Currency:  "USD",
					})
				}
				if ramPrice > 0 {
					allRows = append(allRows, storage.PricingRow{
						Provider:  "gcp",
						Region:    region,
						SKUName:   famName + "-ram",
						SKUType:   "ram",
						UnitType:  "hour",
						Lifecycle: lifecycle,
						OS:        "linux",
						UnitPrice: ramPrice,
						Currency:  "USD",
					})
				}
			}
		}
	}

	// Add OS License Pricing (approximate)
	for _, region := range regions {
		// Windows Server license (~$0.04 per vCPU/hour)
		allRows = append(allRows, storage.PricingRow{
			Provider:  "gcp",
			Region:    region,
			SKUName:   "windows-server-license",
			SKUType:   "os-license",
			UnitType:  "hour", // per vCPU hour
			Lifecycle: "on-demand",
			OS:        "windows",
			UnitPrice: 0.04,
			Currency:  "USD",
		})

		// RHEL license (~$0.06 per vCPU/hour)
		allRows = append(allRows, storage.PricingRow{
			Provider:  "gcp",
			Region:    region,
			SKUName:   "rhel-license",
			SKUType:   "os-license",
			UnitType:  "hour", // per vCPU hour
			Lifecycle: "on-demand",
			OS:        "rhel",
			UnitPrice: 0.06,
			Currency:  "USD",
		})
	}

	// Add Load Balancer Pricing
	for _, region := range regions {
		// Forwarding rule (fixed hourly cost)
		allRows = append(allRows, storage.PricingRow{
			Provider:  "gcp",
			Region:    region,
			SKUName:   "lb-forwarding-rule",
			SKUType:   "loadbalancer",
			UnitType:  "hour",
			Lifecycle: "on-demand",
			OS:        "linux",
			UnitPrice: 0.025,
			Currency:  "USD",
		})

		// Data processing (per GB)
		allRows = append(allRows, storage.PricingRow{
			Provider:  "gcp",
			Region:    region,
			SKUName:   "lb-data-processing",
			SKUType:   "loadbalancer",
			UnitType:  "gb",
			Lifecycle: "on-demand",
			OS:        "linux",
			UnitPrice: 0.008, // $0.008 per GB
			Currency:  "USD",
		})
	}

	// Add Network Egress Pricing
	for _, region := range regions {
		// Internet egress (tiered, using average)
		allRows = append(allRows, storage.PricingRow{
			Provider:  "gcp",
			Region:    region,
			SKUName:   "egress-internet",
			SKUType:   "network",
			UnitType:  "gb",
			Lifecycle: "on-demand",
			OS:        "linux",
			UnitPrice: 0.12, // $0.12 per GB (average for first 10TB)
			Currency:  "USD",
		})

		// Inter-region egress
		allRows = append(allRows, storage.PricingRow{
			Provider:  "gcp",
			Region:    region,
			SKUName:   "egress-inter-region",
			SKUType:   "network",
			UnitType:  "gb",
			Lifecycle: "on-demand",
			OS:        "linux",
			UnitPrice: 0.01, // $0.01 per GB
			Currency:  "USD",
		})
	}

	return allRows, nil
}

func makeRow(region, sku, skuType, lifecycle string, price float64) storage.PricingRow {
	return storage.PricingRow{
		Provider:  "gcp",
		Region:    region,
		SKUName:   sku,
		SKUType:   skuType,
		UnitType:  "hour", // Default for synthesized machine types
		Lifecycle: lifecycle,
		OS:        "linux",
		UnitPrice: price,
		Currency:  "USD",
	}
}
