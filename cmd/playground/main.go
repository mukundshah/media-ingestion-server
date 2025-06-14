package main

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/gabriel-vasile/mimetype"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"

	"media-ingestion-server/internal/config"
	"media-ingestion-server/internal/processor"
)

// Response represents the server's response structure
type Response struct {
	Job struct {
		ID       string                  `json:"id"`
		Metadata *processor.FileMetadata `json:"metadata"`
	} `json:"job"`
}

// S3Error represents the error response from S3
type S3Error struct {
	XMLName   xml.Name `xml:"Error"`
	Code      string   `xml:"Code"`
	Message   string   `xml:"Message"`
	RequestID string   `xml:"RequestId"`
}

func main() {
	fmt.Println("\n=== Configuration ===")
	fmt.Printf("Endpoint: %s\n", fmt.Sprintf("%s:%d", config.Host, config.Port))
	fmt.Printf("Username: %s\n", config.Username)
	fmt.Printf("Password: %s\n", config.Password)
	fmt.Printf("Bucket: %s\n", config.Bucket)

	// Initialize MinIO client
	endpoint := fmt.Sprintf("%s:%d", config.Host, config.Port)
	minioClient, err := minio.New(endpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(config.Username, config.Password, ""),
		Secure: false, // Use HTTP for local testing
		Region: "us-east-1",
	})
	if err != nil {
		log.Fatalf("Error creating MinIO client: %v", err)
	}

	// Test both normal and raw upload modes
	testModes := []struct {
		name    string
		rawMode bool
	}{
		{"Standard Mode", false},
		{"Raw Mode", true},
	}

	for _, mode := range testModes {
		fmt.Printf("\n=== Test Mode: %s ===\n", mode.name)
		fmt.Println("\n=== File Information ===")
		// Test file to upload
		testFile := "sample_1280x720_surfing_with_audio.mkv"
		content, err := os.ReadFile(testFile)
		if err != nil {
			log.Fatalf("Error reading test file: %v", err)
		}

		// Detect content type
		mtype := mimetype.Detect(content)
		contentType := mtype.String()
		fmt.Printf("File: %s\n", testFile)
		fmt.Printf("Size: %d bytes\n", len(content))
		fmt.Printf("Content-Type: %s\n", contentType)
		fmt.Printf("Raw Mode: %v\n", mode.rawMode)

		// Context with timeout
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
		defer cancel()

		fmt.Println("\n=== Upload Test ===")
		// Generate presigned URL for PUT (upload)
		putURL, err := minioClient.PresignedPutObject(ctx, config.Bucket, fmt.Sprintf("test/%s/%s", mode.name, testFile), time.Hour)
		if err != nil {
			log.Fatalf("Error generating presigned PUT URL: %v", err)
		}

		// Add raw parameter if in raw mode
		if mode.rawMode {
			parsedURL, err := url.Parse(putURL.String())
			if err != nil {
				log.Fatalf("Error parsing URL: %v", err)
			}
			q := parsedURL.Query()
			q.Set("raw", "true")
			parsedURL.RawQuery = q.Encode()
			putURL = parsedURL
		}

		fmt.Printf("Presigned PUT URL: %s\n", putURL.String())

		// Upload file using presigned URL
		file, err := os.Open(testFile)
		if err != nil {
			log.Fatalf("Error opening test file: %v", err)
		}
		defer file.Close()

		// Create PUT request
		putReq, err := http.NewRequest(http.MethodPut, putURL.String(), bytes.NewReader(content))
		if err != nil {
			log.Fatalf("Error creating PUT request: %v", err)
		}
		putReq.Header.Set("Content-Type", contentType)

		// Send PUT request
		client := &http.Client{}
		resp, err := client.Do(putReq)
		if err != nil {
			log.Fatalf("Error uploading file: %v", err)
		}
		defer resp.Body.Close()

		body, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusOK {
			log.Fatalf("Upload failed with status %d: %s", resp.StatusCode, string(body))
		}
		fmt.Println("✓ File uploaded successfully!")

		// Pretty print the response JSON
		var prettyJSON bytes.Buffer
		if err := json.Indent(&prettyJSON, body, "", "  "); err != nil {
			log.Fatalf("Error formatting JSON response: %v", err)
		}
		fmt.Printf("\nServer Response:\n%s\n", prettyJSON.String())

		// Parse the response to get the path
		var response Response
		if err := json.Unmarshal(body, &response); err != nil {
			log.Fatalf("Error parsing response: %v", err)
		}

		if response.Job.Metadata == nil || response.Job.Metadata.Key == "" {
			log.Fatalf("No path in response")
		}

		fmt.Println("\n=== Download Test ===")
		// Use the path from the response for the GET request
		objectKey := response.Job.Metadata.Key
		fmt.Printf("Object Key: %s\n", objectKey)

		// Generate presigned URL for GET (download)
		getURL, err := minioClient.PresignedGetObject(ctx, config.Bucket, objectKey, 24*time.Hour, nil)
		if err != nil {
			log.Fatalf("Error generating presigned GET URL: %v", err)
		}
		fmt.Printf("Presigned GET URL: %s\n", getURL.String())

		// Download file using presigned URL
		resp, err = http.Get(getURL.String())
		if err != nil {
			log.Fatalf("Error downloading file: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(resp.Body)
			log.Fatalf("Download failed with status %d: %s", resp.StatusCode, string(body))
		}

		// Read and verify content
		downloadedContent, err := io.ReadAll(resp.Body)
		if err != nil {
			log.Fatalf("Error reading downloaded content: %v", err)
		}

		if string(downloadedContent) == string(content) {
			fmt.Println("✓ File downloaded and content verified successfully!")
		} else {
			log.Fatalf("Downloaded content does not match original content!")
		}

		fmt.Println("\nResponse Headers:")
		for key, values := range resp.Header {
			fmt.Printf("  %s: %v\n", key, values)
		}

		// Test invalid signature only once
		if !mode.rawMode {
			fmt.Println("\n=== Invalid Signature Test ===")
			// Test invalid signature by replacing the original signature
			parsedURL, err := url.Parse(getURL.String())
			if err != nil {
				log.Fatalf("Error parsing URL: %v", err)
			}

			// Get the query parameters
			queryParams := parsedURL.Query()

			// Replace the original signature with an invalid one
			queryParams.Set("X-Amz-Signature", "invalid")

			// Update the URL with modified query parameters
			parsedURL.RawQuery = queryParams.Encode()
			invalidURL := parsedURL.String()

			fmt.Printf("Testing URL: %s\n", invalidURL)
			resp, err = http.Get(invalidURL)
			if err != nil {
				log.Fatalf("Error testing invalid signature: %v", err)
			}
			defer resp.Body.Close()

			body, _ = io.ReadAll(resp.Body)
			if resp.StatusCode != http.StatusForbidden {
				log.Fatalf("Expected status code %d for invalid signature, got %d: %s", http.StatusForbidden, resp.StatusCode, string(body))
			}

			// Pretty print the error response XML
			fmt.Printf("\nError Response (Status %d):\n", resp.StatusCode)
			if strings.Contains(resp.Header.Get("Content-Type"), "xml") {
				var s3err S3Error
				if err := xml.Unmarshal(body, &s3err); err == nil {
					// Re-marshal with indentation
					prettyXML, err := xml.MarshalIndent(s3err, "", "  ")
					if err == nil {
						fmt.Printf("%s\n", string(prettyXML))
					} else {
						fmt.Printf("%s\n", string(body))
					}
				} else {
					fmt.Printf("Error parsing XML: %v\nRaw response: %s\n", err, string(body))
				}
			} else {
				fmt.Printf("%s\n", string(body))
			}

			fmt.Println("\n✓ Invalid signature test passed!")
		}
	}

	fmt.Println("\n=== All Tests Completed Successfully ===")
}
