package uploader

import (
	"bytes"
	"context"
	"fmt"
	"io"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// AWSUploader uploads to AWS S3
type AWSUploader struct {
	client     *s3.Client
	bucketName string
}

// NewAWSUploader creates a new AWS uploader
func NewAWSUploader(ctx context.Context, bucketName string) (*AWSUploader, error) {
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to load AWS config: %w", err)
	}

	client := s3.NewFromConfig(cfg)

	return &AWSUploader{
		client:     client,
		bucketName: bucketName,
	}, nil
}

// Upload uploads data to AWS S3
func (u *AWSUploader) Upload(ctx context.Context, path string, data io.Reader) error {
	// Read all data into buffer (S3 SDK requires seekable reader or known size)
	buf := new(bytes.Buffer)
	if _, err := io.Copy(buf, data); err != nil {
		return fmt.Errorf("failed to read data: %w", err)
	}

	_, err := u.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(u.bucketName),
		Key:    aws.String(path),
		Body:   bytes.NewReader(buf.Bytes()),
	})

	if err != nil {
		return fmt.Errorf("failed to upload to S3: %w", err)
	}

	return nil
}

// GetProviderName returns the provider name
func (u *AWSUploader) GetProviderName() string {
	return "aws"
}
