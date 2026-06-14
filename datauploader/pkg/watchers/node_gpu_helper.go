package watchers

import "strings"

// extractGPUType extracts GPU type for pricing (mainly for GCP)
// For AWS/Azure, GPU is included in instance type SKU
func extractGPUType(labels map[string]string, instanceType, providerID string) string {
	// Check for NVIDIA GPU product label (most reliable)
	if product, ok := labels["nvidia.com/gpu.product"]; ok {
		// Examples: "Tesla-T4", "Tesla-V100-SXM2-16GB", "NVIDIA-A100-SXM4-40GB"
		product = strings.ToLower(product)
		if strings.Contains(product, "a100") {
			if strings.Contains(product, "80gb") {
				return "nvidia-a100-80gb"
			}
			return "nvidia-a100"
		}
		if strings.Contains(product, "v100") {
			return "nvidia-v100"
		}
		if strings.Contains(product, "p100") {
			return "nvidia-p100"
		}
		if strings.Contains(product, "t4") {
			return "nvidia-t4"
		}
		if strings.Contains(product, "l4") {
			return "nvidia-l4"
		}
		if strings.Contains(product, "p4") {
			return "nvidia-p4"
		}
		if strings.Contains(product, "k80") {
			return "nvidia-k80"
		}
	}

	// For GCP, check cloud.google.com/gke-accelerator label
	if accelerator, ok := labels["cloud.google.com/gke-accelerator"]; ok {
		// Examples: "nvidia-tesla-t4", "nvidia-tesla-v100", "nvidia-tesla-a100"
		return strings.ToLower(accelerator)
	}

	// Parse from GCP instance type (A2 family has embedded GPU info)
	if strings.Contains(providerID, "gce") && strings.HasPrefix(instanceType, "a2-") {
		// a2-highgpu-1g, a2-highgpu-2g, a2-highgpu-4g, a2-highgpu-8g, a2-megagpu-16g, a2-ultragpu-1g, etc.
		// A2 family uses A100 GPUs
		// 1g/2g/4g/8g = number of A100 GPUs (40GB each)
		// megagpu-16g = 16x A100 40GB
		// ultragpu = A100 80GB
		if strings.Contains(instanceType, "ultragpu") {
			return "nvidia-a100-80gb"
		}
		return "nvidia-a100"
	}

	// Fallback: generic GPU
	return "gpu-generic"
}
