package uploader

import (
	"context"
	"fmt"
	"io"

	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
)

// AzureUploader uploads to Azure Blob Storage
type AzureUploader struct {
	client        *azblob.Client
	containerName string
}

// NewAzureUploader creates a new Azure uploader
// If connectionString is provided, it uses it.
// If connectionString is empty, it uses DefaultAzureCredential with accountName.
// NewAzureUploader creates a new Azure blob uploader using Workload Identity
func NewAzureUploader(accountName, containerName string) (*AzureUploader, error) {
	if accountName == "" || containerName == "" {
		return nil, fmt.Errorf("accountName and containerName must be provided")
	}

	// Use DefaultAzureCredential (supports Workload Identity, Managed Identity, CLI, etc.)
	cred, err := azidentity.NewDefaultAzureCredential(nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create default azure credential: %w", err)
	}

	serviceURL := fmt.Sprintf("https://%s.blob.core.windows.net/", accountName)
	client, err := azblob.NewClient(serviceURL, cred, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create Azure client with credential: %w", err)
	}

	return &AzureUploader{
		client:        client,
		containerName: containerName,
	}, nil
}

// Upload uploads data to Azure Blob Storage
func (u *AzureUploader) Upload(ctx context.Context, path string, data io.Reader) error {
	_, err := u.client.UploadStream(ctx, u.containerName, path, data, nil)
	if err != nil {
		return fmt.Errorf("failed to upload to Azure: %w", err)
	}
	return nil
}

// GetProviderName returns the provider name
func (u *AzureUploader) GetProviderName() string {
	return "azure"
}
