package uploader

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// LocalUploader uploads data to a local directory (simulating cloud storage)
type LocalUploader struct {
	baseDir string
}

// NewLocalUploader creates a new local uploader
func NewLocalUploader(baseDir string) (*LocalUploader, error) {
	if err := os.MkdirAll(baseDir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create upload directory: %w", err)
	}
	return &LocalUploader{baseDir: baseDir}, nil
}

// Upload writes data to a file in the local directory
func (u *LocalUploader) Upload(ctx context.Context, path string, data io.Reader) error {
	fullPath := filepath.Join(u.baseDir, path)
	dir := filepath.Dir(fullPath)

	if err := os.MkdirAll(dir, 0755); err != nil {
		return fmt.Errorf("failed to create directory %s: %w", dir, err)
	}

	file, err := os.Create(fullPath)
	if err != nil {
		return fmt.Errorf("failed to create file %s: %w", fullPath, err)
	}
	defer file.Close()

	if _, err := io.Copy(file, data); err != nil {
		return fmt.Errorf("failed to write data: %w", err)
	}

	return nil
}

// GetProviderName returns the name of the provider
func (u *LocalUploader) GetProviderName() string {
	return "local-upload"
}
