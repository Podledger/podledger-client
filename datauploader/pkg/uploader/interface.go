package uploader

import (
	"context"
	"io"
)

// Uploader is the interface for cloud storage uploaders
type Uploader interface {
	// Upload uploads data to cloud storage at the specified path
	Upload(ctx context.Context, path string, data io.Reader) error

	// GetProviderName returns the name of the cloud provider
	GetProviderName() string
}
