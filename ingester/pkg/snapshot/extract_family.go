package snapshot

import "strings"

// extractFamily extracts the machine family from instance type name
// E.g., "n2d-standard-4" -> "n2d", "e2-micro" -> "e2"
func extractFamily(instanceType string) string {
	parts := strings.Split(instanceType, "-")
	if len(parts) >= 2 {
		// For most GCP types like "n2d-standard-4", "e2-micro", family is first part
		return parts[0]
	}
	return ""
}
