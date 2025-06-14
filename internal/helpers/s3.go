package helpers

import (
	"context"
	"encoding/json"
	"net/url"
	"strings"
	"sync"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"

	"media-ingestion-server/internal/config"
	"media-ingestion-server/internal/logger"
)

var (
	minioClient *minio.Client
	once        sync.Once
)

func initS3() {
	var err error
	logger.Info("Initializing S3 client with endpoint: %s", config.AWS.S3.EndpointURL)

	endpointURL, err := url.Parse(config.AWS.S3.EndpointURL)
	if err != nil {
		logger.Error(err, "Failed to parse S3 endpoint URL: %s", config.AWS.S3.EndpointURL)
		panic(err)
	}

	minioClient, err = minio.New(endpointURL.Host, &minio.Options{
		Creds:  credentials.NewStaticV4(config.AWS.S3.AccessKeyID, config.AWS.S3.SecretAccessKey, ""),
		Secure: config.AWS.S3.UseSSL,
		Region: config.AWS.S3.Region,
	})
	if err != nil {
		logger.Error(err, "Failed to initialize S3 client")
		panic(err)
	}
	logger.Info("Successfully initialized S3 client")
}

func GetMinioClient() *minio.Client {
	once.Do(initS3)
	return minioClient
}

func OverrideWithCustomDomain(presignedURL *url.URL) *url.URL {
	if config.AWS.S3.CustomDomain == "" {
		return presignedURL
	}

	logger.Debug("Overriding S3 URL with custom domain: %s", config.AWS.S3.CustomDomain)
	// Replace host with custom domain
	presignedURL.Host = config.AWS.S3.CustomDomain

	// Ensure scheme is correct based on UseSSL
	if config.AWS.S3.UseSSL {
		presignedURL.Scheme = "https"
	} else {
		presignedURL.Scheme = "http"
	}

	return presignedURL
}

// Generate presigned URL for upload
func GetPresignedUploadURL(ctx context.Context, key string) (string, error) {
	logger.Debug("Generating presigned upload URL for key: %s", key)
	client := GetMinioClient()

	// Handle case where Prefix is an empty string
	fullKey := strings.TrimPrefix(key, "/")

	if config.AWS.S3.Prefix != "" {
		fullKey = strings.TrimSuffix(config.AWS.S3.Prefix, "/") + "/" + fullKey
	}

	// Get presigned URL for upload
	url, err := client.PresignedPutObject(ctx, config.AWS.S3.Bucket, fullKey, config.AWS.S3.PresignedURLExpiry)
	if err != nil {
		logger.Error(err, "Failed to generate presigned upload URL for key: %s", key)
		return "", err
	}

	logger.Debug("Successfully generated presigned upload URL for key: %s", key)
	return OverrideWithCustomDomain(url).String(), nil
}

// Generate presigned URL for download
func GetPresignedDownloadURL(ctx context.Context, key string) (string, error) {
	logger.Debug("Generating presigned download URL for key: %s", key)
	client := GetMinioClient()

	// Handle case where Prefix is an empty string
	fullKey := strings.TrimPrefix(key, "/")

	if config.AWS.S3.Prefix != "" {
		fullKey = strings.TrimSuffix(config.AWS.S3.Prefix, "/") + "/" + fullKey
	}

	// Get presigned URL for download
	url, err := client.PresignedGetObject(ctx, config.AWS.S3.Bucket, fullKey, config.AWS.S3.PresignedURLExpiry, nil)
	if err != nil {
		logger.Error(err, "Failed to generate presigned download URL for key: %s", key)
		return "", err
	}

	logger.Debug("Successfully generated presigned download URL for key: %s", key)
	return OverrideWithCustomDomain(url).String(), nil
}

func GetPublicURL(key string) string {
	logger.Debug("Generating public URL for key: %s", key)
	fullKey := strings.TrimPrefix(key, "/")

	if config.AWS.S3.Prefix != "" {
		fullKey = strings.TrimSuffix(config.AWS.S3.Prefix, "/") + "/" + fullKey
	}

	endpointURL := GetMinioClient().EndpointURL()
	endpointURL.Path = fullKey

	url := OverrideWithCustomDomain(endpointURL).String()
	logger.Debug("Generated public URL: %s", url)
	return url
}

// ReplaceContentWithPresignedURLs is a helper function that replaces file content with presigned URLs
func ReplaceContentWithPresignedURLs(content []byte) ([]byte, error) {
	logger.Debug("Replacing content with presigned URLs")
	var contentArray []map[string]interface{}
	if err := json.Unmarshal(content, &contentArray); err != nil {
		logger.Error(err, "Failed to unmarshal content array")
		return nil, err
	}

	for i, item := range contentArray {
		if itemType, ok := item["type"].(string); ok {
			if itemType == "file" || itemType == "image" || itemType == "audio" || itemType == "video" {
				if fileName, ok := item["content"].(string); ok {
					logger.Debug("Generating presigned URL for file: %s", fileName)
					presignedURL, err := GetPresignedDownloadURL(context.Background(), fileName)
					if err != nil {
						logger.Error(err, "Failed to generate presigned URL for file: %s", fileName)
						return nil, err
					}
					contentArray[i]["content"] = presignedURL
				}
			}
		}
	}

	result, err := json.Marshal(contentArray)
	if err != nil {
		logger.Error(err, "Failed to marshal content array with presigned URLs")
		return nil, err
	}

	logger.Debug("Successfully replaced content with presigned URLs")
	return result, nil
}
