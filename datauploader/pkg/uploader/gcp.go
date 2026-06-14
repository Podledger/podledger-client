package uploader

import (
	"context"
	"fmt"
	"io"

	"cloud.google.com/go/storage"
)

// GCPUploader uploads to Google Cloud Storage
type GCPUploader struct {
	client     *storage.Client
	bucketName string
}

// NewGCPUploader creates a new GCP uploader
func NewGCPUploader(ctx context.Context, bucketName string) (*GCPUploader, error) {
	client, err := storage.NewClient(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to create GCP client: %w", err)
	}

	return &GCPUploader{
		client:     client,
		bucketName: bucketName,
	}, nil
}

// Upload uploads data to Google Cloud Storage
func (u *GCPUploader) Upload(ctx context.Context, path string, data io.Reader) error {
	obj := u.client.Bucket(u.bucketName).Object(path)
	writer := obj.NewWriter(ctx)

	if _, err := io.Copy(writer, data); err != nil {
		writer.Close()
		return fmt.Errorf("failed to write to GCP: %w", err)
	}

	if err := writer.Close(); err != nil {
		return fmt.Errorf("failed to close GCP writer: %w", err)
	}

	return nil
}

// GetProviderName returns the provider name
func (u *GCPUploader) GetProviderName() string {
	return "gcp"
}

// Close closes the GCP client
func (u *GCPUploader) Close() error {
	return u.client.Close()
}
