package pricing

import "strings"

// detectGPUType extracts the GPU type from SKU description
// E.g., "Nvidia Tesla T4 GPU" -> "nvidia-t4"
func detectGPUType(desc string) string {
desc = strings.ToLower(desc)

// NVIDIA GPUs
if strings.Contains(desc, "a100") {
if strings.Contains(desc, "80gb") {
return "nvidia-a100-80gb"
}
return "nvidia-a100"
}
if strings.Contains(desc, "v100") {
return "nvidia-v100"
}
if strings.Contains(desc, "p100") {
return "nvidia-p100"
}
if strings.Contains(desc, "t4") {
return "nvidia-t4"
}
if strings.Contains(desc, "l4") {
return "nvidia-l4"
}
if strings.Contains(desc, "p4") {
return "nvidia-p4"
}
if strings.Contains(desc, "k80") {
return "nvidia-k80"
}

// Generic fallback
if strings.Contains(desc, "gpu") {
return "gpu-generic"
}

return ""
}
