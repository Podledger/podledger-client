package pricing

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	"github.com/podledger/podledger-ingester/pkg/storage"
)

type AWS struct {
	ec2Client *ec2.Client
}

func NewAWS(ctx context.Context, region string) (*AWS, error) {
	// Load AWS config for EC2 API (spot pricing)
	cfg, err := config.LoadDefaultConfig(ctx, config.WithRegion(region))
	if err != nil {
		return nil, fmt.Errorf("unable to load SDK config: %w", err)
	}

	return &AWS{
		ec2Client: ec2.NewFromConfig(cfg),
	}, nil
}

func (a *AWS) Name() string { return "aws" }

func (a *AWS) Fetch(ctx context.Context, regions []string) ([]storage.PricingRow, error) {
	log.Println("Fetching AWS Pricing (Bulk File + Spot API)...")

	var allRows []storage.PricingRow

	// 1. Fetch On-Demand pricing from AWS Bulk Pricing File
	onDemandRows, err := a.fetchBulkPricing(ctx, regions)
	if err != nil {
		log.Printf("Warning: Failed to fetch AWS bulk pricing: %v", err)
	} else {
		allRows = append(allRows, onDemandRows...)
	}

	// 2. Fetch Spot pricing from EC2 API
	spotRows, err := a.fetchSpotPricing(ctx, regions)
	if err != nil {
		log.Printf("Warning: Failed to fetch AWS spot pricing: %v", err)
	} else {
		allRows = append(allRows, spotRows...)
	}

	log.Printf("Fetched %d pricing rows from AWS", len(allRows))
	return allRows, nil
}

// fetchBulkPricing downloads AWS region-specific pricing files and parses them.
// Uses per-region URLs (much smaller than the global file) to avoid OOM.
func (a *AWS) fetchBulkPricing(ctx context.Context, regions []string) ([]storage.PricingRow, error) {
	var allRows []storage.PricingRow
	client := &http.Client{Timeout: 120 * time.Second}

	for _, region := range regions {
		// Region-specific pricing file is ~5-20MB vs ~500MB for the global file
		bulkURL := fmt.Sprintf(
			"https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonEC2/current/%s/index.json",
			region,
		)
		log.Printf("Downloading AWS pricing for region %s...", region)

		rows, err := a.fetchRegionPricing(ctx, client, region, bulkURL)
		if err != nil {
			log.Printf("Warning: failed to fetch pricing for region %s: %v", region, err)
			continue
		}
		allRows = append(allRows, rows...)
		log.Printf("Extracted %d on-demand pricing rows for region %s", len(rows), region)
	}

	return allRows, nil
}

// fetchRegionPricing fetches and parses the pricing file for a single region.
func (a *AWS) fetchRegionPricing(ctx context.Context, client *http.Client, region, url string) ([]storage.PricingRow, error) {
	resp, err := client.Get(url)
	if err != nil {
		return nil, fmt.Errorf("failed to download: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("download failed with status: %d", resp.StatusCode)
	}

	// Two-pass over a single in-memory decode — region files are ~5-20MB so this is safe.
	var bulkData struct {
		Products map[string]struct {
			Attributes struct {
				InstanceType    string `json:"instanceType"`
				RegionCode      string `json:"regionCode"`
				OperatingSystem string `json:"operatingSystem"`
				Tenancy         string `json:"tenancy"`
				PreInstalledSw  string `json:"preInstalledSw"`
				VolumeApiName   string `json:"volumeApiName"`
				ProductFamily   string `json:"productFamily"`
			} `json:"attributes"`
			ProductFamily string `json:"productFamily"`
		} `json:"products"`
		Terms struct {
			OnDemand map[string]map[string]struct {
				PriceDimensions map[string]struct {
					PricePerUnit struct {
						USD string `json:"USD"`
					} `json:"pricePerUnit"`
				} `json:"priceDimensions"`
			} `json:"OnDemand"`
		} `json:"terms"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&bulkData); err != nil {
		return nil, fmt.Errorf("failed to parse: %w", err)
	}

	var rows []storage.PricingRow

	for productSKU, product := range bulkData.Products {
		attrs := product.Attributes
		if attrs.RegionCode == "" {
			continue
		}

		switch {
		case product.ProductFamily == "Compute Instance":
			if attrs.Tenancy != "Shared" || (attrs.PreInstalledSw != "NA" && attrs.PreInstalledSw != "") {
				continue
			}
			price := a.extractPrice(bulkData.Terms.OnDemand[productSKU])
			if price == 0 {
				continue
			}
			os := mapOS(attrs.OperatingSystem)
			rows = append(rows, storage.PricingRow{
				Provider:  "aws",
				Region:    attrs.RegionCode,
				SKUName:   attrs.InstanceType,
				SKUType:   "compute",
				UnitType:  "hour",
				Lifecycle: "on-demand",
				OS:        os,
				UnitPrice: price,
				Currency:  "USD",
			})

		case product.ProductFamily == "Storage" && attrs.VolumeApiName != "":
			price := a.extractPrice(bulkData.Terms.OnDemand[productSKU])
			if price == 0 {
				continue
			}
			rows = append(rows, storage.PricingRow{
				Provider:  "aws",
				Region:    attrs.RegionCode,
				SKUName:   attrs.VolumeApiName,
				SKUType:   "storage",
				UnitType:  "hour",
				Lifecycle: "on-demand",
				OS:        "linux",
				UnitPrice: price,
				Currency:  "USD",
			})

		case strings.Contains(product.ProductFamily, "Load Balancer"):
			price := a.extractPrice(bulkData.Terms.OnDemand[productSKU])
			if price == 0 {
				continue
			}
			skuName := "classic-elb"
			if strings.Contains(product.ProductFamily, "Application") {
				skuName = "alb"
			} else if strings.Contains(product.ProductFamily, "Network") {
				skuName = "nlb"
			}
			rows = append(rows, storage.PricingRow{
				Provider:  "aws",
				Region:    attrs.RegionCode,
				SKUName:   skuName,
				SKUType:   "network",
				UnitType:  "hour",
				Lifecycle: "on-demand",
				OS:        "linux",
				UnitPrice: price,
				Currency:  "USD",
			})
		}
	}

	return rows, nil
}

func mapOS(operatingSystem string) string {
	lower := strings.ToLower(operatingSystem)
	switch {
	case strings.Contains(lower, "windows"):
		return "windows"
	case strings.Contains(lower, "rhel"):
		return "rhel"
	case strings.Contains(lower, "suse"):
		return "suse"
	default:
		return "linux"
	}
}

// extractPrice extracts USD price from OnDemand terms
func (a *AWS) extractPrice(terms map[string]struct {
	PriceDimensions map[string]struct {
		PricePerUnit struct {
			USD string `json:"USD"`
		} `json:"pricePerUnit"`
	} `json:"priceDimensions"`
}) float64 {
	for _, term := range terms {
		for _, dim := range term.PriceDimensions {
			if price, err := strconv.ParseFloat(dim.PricePerUnit.USD, 64); err == nil && price > 0 {
				return price
			}
		}
	}
	return 0
}

// fetchSpotPricing fetches current spot prices from EC2 API
func (a *AWS) fetchSpotPricing(ctx context.Context, regions []string) ([]storage.PricingRow, error) {
	log.Println("Fetching AWS Spot pricing from EC2 API...")

	var allRows []storage.PricingRow

	for _, region := range regions {
		// Create region-specific EC2 client
		cfg, err := config.LoadDefaultConfig(ctx, config.WithRegion(region))
		if err != nil {
			log.Printf("Failed to create config for region %s: %v", region, err)
			continue
		}
		ec2Client := ec2.NewFromConfig(cfg)

		// Fetch spot price history (last hour)
		input := &ec2.DescribeSpotPriceHistoryInput{
			StartTime:           aws.Time(time.Now().Add(-1 * time.Hour)),
			ProductDescriptions: []string{"Linux/UNIX", "Windows", "Red Hat Enterprise Linux"},
			MaxResults:          aws.Int32(1000), // Max per request
		}

		// Paginate through results
		paginator := ec2.NewDescribeSpotPriceHistoryPaginator(ec2Client, input)
		spotPrices := make(map[string]map[string]float64) // [instanceType][os] = price

		for paginator.HasMorePages() {
			page, err := paginator.NextPage(ctx)
			if err != nil {
				log.Printf("Failed to fetch spot prices for region %s: %v", region, err)
				break
			}

			for _, history := range page.SpotPriceHistory {
				if history.InstanceType == "" || history.SpotPrice == nil {
					continue
				}

				instanceType := string(history.InstanceType)
				price, err := strconv.ParseFloat(*history.SpotPrice, 64)
				if err != nil {
					continue
				}

				// Map product description to OS
				os := "linux"
				if strings.Contains(string(history.ProductDescription), "Windows") {
					os = "windows"
				} else if strings.Contains(string(history.ProductDescription), "Red Hat") {
					os = "rhel"
				}

				// Store latest price per instance type + OS
				if spotPrices[instanceType] == nil {
					spotPrices[instanceType] = make(map[string]float64)
				}
				// Keep the latest (lowest) price
				if existing, ok := spotPrices[instanceType][os]; !ok || price < existing {
					spotPrices[instanceType][os] = price
				}
			}
		}

		// Convert to pricing rows
		for instanceType, osPrices := range spotPrices {
			for os, price := range osPrices {
				allRows = append(allRows, storage.PricingRow{
					Provider:  "aws",
					Region:    region,
					SKUName:   instanceType,
					SKUType:   "compute",
					UnitType:  "hour",
					Lifecycle: "spot",
					OS:        os,
					UnitPrice: price,
					Currency:  "USD",
				})
			}
		}

		log.Printf("Fetched %d spot prices for region %s", len(spotPrices), region)
	}

	log.Printf("Total spot pricing rows: %d", len(allRows))
	return allRows, nil
}
