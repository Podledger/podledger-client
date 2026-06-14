package pricing

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strings"

	"github.com/podledger/podledger-ingester/pkg/storage"
)

// Azure implementation using Public Retail Prices API
type Azure struct{}

func NewAzure() *Azure {
	return &Azure{}
}

func (a *Azure) Name() string { return "azure" }

type azurePriceResponse struct {
	Items []struct {
		CurrencyCode     string  `json:"currencyCode"`
		TierMinimumUnits float64 `json:"tierMinimumUnits"`
		RetailPrice      float64 `json:"retailPrice"`
		UnitPrice        float64 `json:"unitPrice"`
		ArmSkuName       string  `json:"armSkuName"`
		ArmRegionName    string  `json:"armRegionName"`
		SkuName          string  `json:"skuName"`
		ProductName      string  `json:"productName"` // Added to detect Spot in product name
		ServiceName      string  `json:"serviceName"`
		ProductFamily    string  `json:"productFamily"`
		Type             string  `json:"type"`
		MeterName        string  `json:"meterName"`
	} `json:"Items"`
	NextPageLink string `json:"NextPageLink"`
}

func (a *Azure) Fetch(ctx context.Context, regions []string) ([]storage.PricingRow, error) {
	log.Println("Fetching Azure Pricing (Compute + Storage)...")
	// Filter for Virtual Machines OR Storage.
	// OData: (serviceName eq 'Virtual Machines' or serviceName eq 'Storage') and priceType eq 'Consumption'
	baseFilter := "(serviceName eq 'Virtual Machines' or serviceName eq 'Storage') and priceType eq 'Consumption'"

	filter := baseFilter
	if len(regions) > 0 {
		var regionFilters []string
		for _, r := range regions {
			// Azure regions in API are usually lowercase, e.g. 'westus2'
			// Ensure we quote them correctly
			regionFilters = append(regionFilters, fmt.Sprintf("armRegionName eq '%s'", r))
		}
		// Combine with OR
		regionClause := fmt.Sprintf("(%s)", strings.Join(regionFilters, " or "))
		filter = fmt.Sprintf("%s and %s", baseFilter, regionClause)
	}

	// Note: 'Storage' service covers Managed Disks, Blobs, Files, etc.
	// We must URL encode spaces as %20 for the raw string if manually constructing,
	// but purely query params usually handle encoding.
	// However, the original code used raw string with %20.
	// Let's rely on proper string construction replacing spaces with %20 is tedious manually unless we use url.QueryEscape

	// Better approach: use strings.ReplaceAll for simplicity to match previous style
	// or just let the http client handle encoding if we passed params.
	// Existing code: "https://prices.azure.com/api/retail/prices?$filter=..."
	// We will construct the URL carefully.

	// Convert spaces to %20 for the filter string to be safe with the simple string concatenation used below
	encodedFilter := strings.ReplaceAll(filter, " ", "%20")
	endpoint := fmt.Sprintf("https://prices.azure.com/api/retail/prices?$filter=%s", encodedFilter)

	var rows []storage.PricingRow
	client := &http.Client{}

	for endpoint != "" {
		req, err := http.NewRequestWithContext(ctx, "GET", endpoint, nil)
		if err != nil {
			return nil, err
		}

		resp, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		defer resp.Body.Close()

		if resp.StatusCode != 200 {
			return nil, fmt.Errorf("azure api returned status %d", resp.StatusCode)
		}

		var payload azurePriceResponse
		if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
			return nil, err
		}

		for _, item := range payload.Items {
			// Skip things with no explicit SKU name (unless Storage sometimes has SkuName only)
			if item.ArmSkuName == "" && item.SkuName == "" {
				continue
			}

			// Skip "Cloud Services" (legacy/expensive, conflicts with VMs)
			if strings.Contains(item.ProductName, "Cloud Services") {
				continue
			}

			// Normalize SKU Name
			sku := item.ArmSkuName
			if sku == "" {
				sku = item.SkuName
			}

			lifecycle := "on-demand"
			// Detect Spot/Low Priority Indicators (check ProductName, MeterName, and SkuName)
			// Azure uses "Spot" and "Low Priority" to indicate spot instances
			productLower := strings.ToLower(item.ProductName)
			meterLower := strings.ToLower(item.MeterName)
			skuLower := strings.ToLower(item.SkuName)

			if strings.Contains(productLower, "low priority") ||
				strings.Contains(meterLower, "low priority") {
				lifecycle = "low-priority"
			} else if strings.Contains(productLower, "spot") ||
				strings.Contains(meterLower, "spot") ||
				strings.Contains(skuLower, "spot") {
				lifecycle = "spot"
			}

			// Normalize SKU name for matching (Strip " Spot" suffix if present)
			if strings.HasSuffix(sku, " Spot") {
				sku = strings.TrimSuffix(sku, " Spot")
				// If we haven't already marked it as low-priority, mark as spot
				if lifecycle != "low-priority" {
					lifecycle = "spot"
				}
			}

			row := storage.PricingRow{
				Provider:    "azure",
				Region:      item.ArmRegionName,
				SKUName:     sku,
				SKUType:     "compute",
				Lifecycle:   lifecycle,
				UnitPrice: item.UnitPrice,
				Currency:    item.CurrencyCode,
				OS:          "linux",
			}

			// Distinguish Storage vs Compute
			if item.ServiceName == "Storage" {
				row.SKUType = "storage"
				// Storage usually defines OS as not applicable, PK needs 'linux' default
				row.OS = "linux"
			} else {
				// Compute Logic
				if strings.Contains(strings.ToLower(item.ProductFamily), "windows") ||
					strings.Contains(strings.ToLower(item.ProductName), "windows") {
					row.OS = "windows"
				}
			}

			// Add to list
			rows = append(rows, row)
		}

		endpoint = payload.NextPageLink

		// Bump limit as we now fetch disks too (Managed Disks have many permutations)
		if len(rows) > 25000 {
			log.Printf("Hit limit of 25000 SKUs, stopping. Fetched %d rows.", len(rows))
			break
		}
	}

	return rows, nil
}
