package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"log"
	"mime/multipart"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/minio/minio-go/v7"
	"github.com/nrednav/cuid2"

	"media-ingestion-server/internal/config"
	"media-ingestion-server/internal/helpers"
	"media-ingestion-server/internal/logger"
	"media-ingestion-server/internal/processor"
	"media-ingestion-server/internal/storage"
)

// activeJobs tracks currently processing jobs
var (
	activeJobs sync.Map
)

// Send webhook notification if configured
func sendWebhookNotification(job *processor.Job) error {
	if config.Webhook.URL == "" {
		return nil
	}

	// Prepare webhook payload
	payload := gin.H{
		"jobId":     job.ID,
		"status":    job.Status,
		"filename":  job.Filename,
		"createdAt": job.CreatedAt,
		"updatedAt": job.UpdatedAt,
		"metadata":  job.Metadata,
	}

	// Convert payload to JSON
	jsonPayload, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("failed to marshal webhook payload: %v", err)
	}

	// Create HTTP request
	req, err := http.NewRequest(http.MethodPost, config.Webhook.URL, bytes.NewBuffer(jsonPayload))
	if err != nil {
		return fmt.Errorf("failed to create webhook request: %v", err)
	}

	// Set headers
	req.Header.Set("Content-Type", "application/json")
	if config.Webhook.Secret != "" {
		// Calculate HMAC signature using webhook secret
		mac := hmac.New(sha256.New, []byte(config.Webhook.Secret))
		mac.Write(jsonPayload)
		signature := hex.EncodeToString(mac.Sum(nil))
		req.Header.Set("X-Webhook-Signature", signature)
	}

	// Send request with timeout
	client := &http.Client{
		Timeout: 10 * time.Second,
	}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("failed to send webhook request: %v", err)
	}
	defer resp.Body.Close()

	// Check response status
	if resp.StatusCode >= 300 {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("webhook request failed with status %d: %s", resp.StatusCode, string(body))
	}

	return nil
}

type S3Error struct {
	Code      string `xml:"Code"`
	Message   string `xml:"Message"`
	RequestID string `xml:"RequestId"`
}

// writeS3Error writes an S3-style error response
func writeS3Error(c *gin.Context, code string, message string, statusCode int) {
	c.Header("Content-Type", "application/xml")
	c.Status(statusCode)

	// Generate request ID and host ID
	requestID := fmt.Sprintf("%d", time.Now().UnixMicro())

	errorResp := struct {
		XMLName xml.Name `xml:"Error"`
		S3Error
	}{
		S3Error: S3Error{
			Code:      code,
			Message:   message,
			RequestID: requestID,
		},
	}

	// Use gin's XML function to properly handle XML encoding
	c.XML(statusCode, errorResp)
}

// getSigningKey generates the key for signing according to AWS Signature V4
func getSigningKey(secret, date, region, service string) []byte {
	kDate := hmac.New(sha256.New, []byte("AWS4"+secret))
	kDate.Write([]byte(date))
	kRegion := hmac.New(sha256.New, kDate.Sum(nil))
	kRegion.Write([]byte(region))
	kService := hmac.New(sha256.New, kRegion.Sum(nil))
	kService.Write([]byte(service))
	kSigning := hmac.New(sha256.New, kService.Sum(nil))
	kSigning.Write([]byte("aws4_request"))
	return kSigning.Sum(nil)
}

// getCanonicalRequest builds the canonical request string
func getCanonicalRequest(c *gin.Context, headers map[string]string) string {
	// Get the canonical URI (path)
	path := c.Request.URL.Path
	segments := strings.Split(path, "/")
	for i, segment := range segments {
		segments[i] = url.PathEscape(segment)
	}
	canonicalURI := strings.Join(segments, "/")

	// Get the canonical query string (sorted by key)
	queryParams := c.Request.URL.Query()
	var queryKeys []string
	for k := range queryParams {
		if k != "X-Amz-Signature" { // Exclude the signature itself
			queryKeys = append(queryKeys, k)
		}
	}
	sort.Strings(queryKeys)

	var canonicalQueryString strings.Builder
	for i, k := range queryKeys {
		if i > 0 {
			canonicalQueryString.WriteString("&")
		}
		canonicalQueryString.WriteString(url.QueryEscape(k))
		canonicalQueryString.WriteString("=")
		// Handle multiple values for the same key
		values := queryParams[k]
		sort.Strings(values) // Sort values for consistent ordering
		canonicalQueryString.WriteString(url.QueryEscape(values[0]))
	}

	// Get the canonical headers
	var canonicalHeaders strings.Builder
	var signedHeaders []string

	// Always include host header
	host := c.Request.Host
	if host == "" {
		host = fmt.Sprintf("%s:%d", config.Host, config.Port)
	}
	canonicalHeaders.WriteString("host:")
	canonicalHeaders.WriteString(host)
	canonicalHeaders.WriteString("\n")
	signedHeaders = append(signedHeaders, "host")

	// Add other headers
	for k, v := range headers {
		if strings.ToLower(k) != "host" { // Skip host if already added
			canonicalHeaders.WriteString(strings.ToLower(k))
			canonicalHeaders.WriteString(":")
			canonicalHeaders.WriteString(strings.TrimSpace(v))
			canonicalHeaders.WriteString("\n")
			signedHeaders = append(signedHeaders, strings.ToLower(k))
		}
	}
	sort.Strings(signedHeaders)

	// Get the payload hash (empty string for presigned URLs)
	payloadHash := "UNSIGNED-PAYLOAD"

	// Build the canonical request
	return fmt.Sprintf("%s\n%s\n%s\n%s\n%s\n%s",
		c.Request.Method,
		canonicalURI,
		canonicalQueryString.String(),
		canonicalHeaders.String(),
		strings.Join(signedHeaders, ";"),
		payloadHash,
	)
}

func VerifyPresignedURL(c *gin.Context) error {
	// Get required query parameters
	signature := c.Query("X-Amz-Signature")
	if signature == "" {
		return fmt.Errorf("missing signature")
	}

	// Get expiration time
	expires := c.Query("X-Amz-Expires")
	if expires == "" {
		return fmt.Errorf("missing expiration")
	}

	// Get credential scope
	credential := c.Query("X-Amz-Credential")
	if credential == "" {
		return fmt.Errorf("missing credential")
	}

	// Verify access key matches our configuration
	credParts := strings.Split(credential, "/")
	if len(credParts) < 5 || credParts[0] != config.Username {
		return fmt.Errorf("invalid access key")
	}

	// Get the date from credential (YYYYMMDD format)
	dateStr := credParts[1]
	if len(dateStr) != 8 {
		return fmt.Errorf("invalid date format in credential")
	}

	// Parse expiration time (in seconds)
	expiresInt, err := strconv.ParseInt(expires, 10, 64)
	if err != nil {
		return fmt.Errorf("invalid expiration format")
	}

	// Get request timestamp
	timestamp := c.Query("X-Amz-Date")
	if timestamp == "" {
		return fmt.Errorf("missing timestamp")
	}

	// Parse the request timestamp
	requestTime, err := time.Parse("20060102T150405Z", timestamp)
	if err != nil {
		return fmt.Errorf("invalid timestamp format")
	}

	// Calculate expiration time
	expirationTime := requestTime.Add(time.Duration(expiresInt) * time.Second)

	// Check if URL has expired
	if time.Now().After(expirationTime) {
		return fmt.Errorf("presigned URL has expired")
	}

	// Verify the algorithm
	algorithm := c.Query("X-Amz-Algorithm")
	if algorithm != "AWS4-HMAC-SHA256" {
		return fmt.Errorf("unsupported signing algorithm")
	}

	// Extract bucket name from the URL path
	pathParts := strings.SplitN(strings.TrimPrefix(c.Request.URL.Path, "/"), "/", 2)
	if len(pathParts) < 2 {
		return fmt.Errorf("invalid URL path format")
	}
	bucketName := pathParts[0]

	// Verify bucket name matches configuration
	if bucketName != config.Bucket {
		return fmt.Errorf("invalid bucket name")
	}

	// Get the region and service from credential
	region := credParts[2]
	service := credParts[3]

	// Get the headers that were signed
	signedHeaders := strings.Split(c.Query("X-Amz-SignedHeaders"), ";")
	headers := make(map[string]string)
	for _, header := range signedHeaders {
		headers[header] = c.GetHeader(header)
	}

	// Reconstruct the canonical request
	canonicalRequest := getCanonicalRequest(c, headers)

	// Create the string to sign
	stringToSign := fmt.Sprintf("%s\n%s\n%s/%s/%s/aws4_request\n%x",
		algorithm,
		timestamp,
		dateStr,
		region,
		service,
		sha256.Sum256([]byte(canonicalRequest)),
	)

	// Generate the signing key
	signingKey := getSigningKey(config.Password, dateStr, region, service)

	// Calculate the signature
	h := hmac.New(sha256.New, signingKey)
	h.Write([]byte(stringToSign))
	calculatedSignature := hex.EncodeToString(h.Sum(nil))

	// Compare signatures using constant time comparison
	if !hmac.Equal([]byte(signature), []byte(calculatedSignature)) {
		return fmt.Errorf("signature verification failed")
	}

	return nil
}

// handleHome serves the upload form
func handleHome(c *gin.Context) {
	c.HTML(http.StatusOK, "index.html", nil)
}

// handleHealth returns server health status
func handleHealth(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{
		"status": "ok",
		"time":   time.Now(),
	})
}

// GetFilePath returns either a local file path or S3 URL
func GetFilePath(ctx context.Context, baseDir, bucket, path string) (string, error) {
	// Check if file exists locally
	localPath := filepath.Join(baseDir, path)
	if _, err := os.Stat(localPath); err == nil {
		return localPath, nil
	}

	// If not found locally and S3 is configured, try to get S3 URL
	if bucket != "" {
		client := helpers.GetMinioClient()
		if client != nil {
			url, err := client.PresignedGetObject(ctx, bucket, path, 24*time.Hour, nil)
			if err != nil {
				return "", fmt.Errorf("failed to generate S3 URL: %v", err)
			}
			return url.String(), nil
		}
	}

	return "", fmt.Errorf("file not found: %s", path)
}

// MoveToS3 moves a file from local storage to S3
func MoveToS3(ctx context.Context, baseDir, bucket, localPath, s3Key string) error {
	if bucket == "" {
		return nil // S3 not configured, skip
	}

	fullPath := filepath.Join(baseDir, localPath)

	// Check if local file exists
	file, err := os.Open(fullPath)
	if err != nil {
		return fmt.Errorf("failed to open local file: %v", err)
	}
	defer file.Close()

	// Detect content type
	buffer := make([]byte, 512)
	_, err = file.Read(buffer)
	if err != nil && err != io.EOF {
		return fmt.Errorf("failed to read file header: %v", err)
	}
	contentType := http.DetectContentType(buffer)

	// Reset file pointer
	if _, err := file.Seek(0, 0); err != nil {
		return fmt.Errorf("failed to reset file pointer: %v", err)
	}

	// Upload to S3
	client := helpers.GetMinioClient()
	if client == nil {
		return fmt.Errorf("S3 client not initialized")
	}

	// Perform upload
	_, err = client.PutObject(ctx, bucket, s3Key, file, -1, minio.PutObjectOptions{
		ContentType: contentType,
	})
	if err != nil {
		return fmt.Errorf("failed to upload to S3: %v", err)
	}

	// Delete local file
	if err := os.Remove(fullPath); err != nil {
		logger.Error(err, "Failed to delete local file after S3 upload")
	}

	return nil
}

// handleStatus returns the status of a specific job
func handleStatus(c *gin.Context) {
	jobID := c.Param("jobId")
	if jobID == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Job ID is required"})
		return
	}

	// Check active jobs first
	if job, ok := activeJobs.Load(jobID); ok {
		c.JSON(http.StatusOK, job)
		return
	}

	// If not found in active jobs, check if files exist
	storageManager := storage.NewStorageManager(config.Bucket)
	paths := storageManager.GetPaths(jobID, "")

	// Check if original file exists either locally or in S3
	_, err := GetFilePath(c.Request.Context(), config.Bucket, config.AWS.S3.Bucket, paths.OriginalKey)
	if err == nil {
		// File exists, return completed status
		c.JSON(http.StatusOK, gin.H{
			"id":        jobID,
			"status":    "completed",
			"createdAt": time.Now(),
			"updatedAt": time.Now(),
		})
		return
	}

	// Job not found
	c.JSON(http.StatusNotFound, gin.H{"error": "Job not found"})
}

// handleJobs returns a list of active jobs
func handleJobs(c *gin.Context) {
	var jobs []interface{}
	activeJobs.Range(func(key, value interface{}) bool {
		jobs = append(jobs, value)
		return true
	})
	c.JSON(http.StatusOK, jobs)
}

func handlePutObject(c *gin.Context) {
	if err := VerifyPresignedURL(c); err != nil {
		writeS3Error(c, "SignatureDoesNotMatch", err.Error(), http.StatusForbidden)
		return
	}

	bucket := c.Param("bucket")
	if bucket != config.Bucket {
		writeS3Error(c, "NoSuchBucket", "The specified bucket does not exist", http.StatusNotFound)
		return
	}

	// URL decode the key after trimming prefix
	key, err := url.QueryUnescape(strings.TrimPrefix(c.Param("key"), "/"))
	if err != nil {
		writeS3Error(c, "InvalidArgument", "Invalid key encoding", http.StatusBadRequest)
		return
	}
	if key == "" {
		writeS3Error(c, "InvalidArgument", "Object key is required", http.StatusBadRequest)
		return
	}

	// Check content length
	contentLength := c.Request.ContentLength
	if contentLength <= 0 {
		writeS3Error(c, "MissingContentLength", "Missing Content-Length header", http.StatusBadRequest)
		return
	}

	// Create a temporary file to store the upload
	tempFile, err := os.CreateTemp("", "upload-*")
	if err != nil {
		writeS3Error(c, "InternalError", "Failed to create temporary file", http.StatusInternalServerError)
		return
	}
	defer os.Remove(tempFile.Name())
	defer tempFile.Close()

	// Copy the request body to the temporary file
	if _, err := io.Copy(tempFile, c.Request.Body); err != nil {
		writeS3Error(c, "InternalError", "Failed to read request body", http.StatusInternalServerError)
		return
	}

	// Rewind the file for reading
	if _, err := tempFile.Seek(0, 0); err != nil {
		writeS3Error(c, "InternalError", "Failed to prepare file for processing", http.StatusInternalServerError)
		return
	}

	// Create a multipart form file from the temporary file
	header := &multipart.FileHeader{
		Filename: filepath.Base(key),
		Size:     contentLength,
	}

	// Process the upload
	job := &processor.Job{
		ID:        cuid2.Generate(),
		Filename:  header.Filename,
		Key:       key,
		Status:    processor.JobStatusPending,
		CreatedAt: time.Now(),
		UpdatedAt: time.Now(),
	}

	// Store job in active jobs
	activeJobs.Store(job.ID, job)

	// Update job status
	job.Status = processor.JobStatusProcessing
	job.UpdatedAt = time.Now()
	activeJobs.Store(job.ID, job)

	// Create stream processor
	streamProcessor := processor.NewStreamProcessor(job, header, processor.ProcessorOptions{
		RawUpload: c.Query("raw") == "true",
		UploadDir: config.Bucket,
		VideoSettings: processor.VideoSettings{
			Width:        config.Transcoding.Video.Width,
			Height:       config.Transcoding.Video.Height,
			VideoBitrate: config.Transcoding.Video.VideoBitrate,
			VideoCodec:   config.Transcoding.Video.VideoCodec,
			AudioCodec:   config.Transcoding.Audio.Codec,
			AudioBitrate: config.Transcoding.Audio.Bitrate,
			Preset:       config.Transcoding.Video.Preset,
			CRF:          config.Transcoding.Video.CRF,
			Format:       config.Transcoding.Video.Format,
			MIMEType:     config.Transcoding.Video.MIMEType,
		},
		AudioSettings: processor.AudioSettings{
			Codec:      config.Transcoding.Audio.Codec,
			Bitrate:    config.Transcoding.Audio.Bitrate,
			Format:     config.Transcoding.Audio.Format,
			SampleRate: config.Transcoding.Audio.SampleRate,
			Channels:   config.Transcoding.Audio.Channels,
			MIMEType:   config.Transcoding.Audio.MIMEType,
		},
		ImageSettings: processor.ImageSettings{
			MaxWidth:      config.Transcoding.Image.MaxWidth,
			MaxHeight:     config.Transcoding.Image.MaxHeight,
			Quality:       config.Transcoding.Image.Quality,
			Format:        config.Transcoding.Image.Format,
			StripMetadata: config.Transcoding.Image.StripMetadata,
			MIMEType:      config.Transcoding.Image.MIMEType,
		},
	})

	// Process the file
	if err := streamProcessor.Process(tempFile); err != nil {
		job.Status = processor.JobStatusFailed
		job.Error = err.Error()
		job.UpdatedAt = time.Now()
		activeJobs.Store(job.ID, job)
		writeS3Error(c, "InternalError", err.Error(), http.StatusInternalServerError)
		return
	}

	// Update job status and metadata
	job.Status = processor.JobStatusCompleted
	job.UpdatedAt = time.Now()
	job.Metadata = streamProcessor.GetMetadata()
	activeJobs.Store(job.ID, job)

	// Start background task to move files to S3 if configured
	if config.AWS.S3.Enabled {
		go func() {
			ctx := context.Background()

			// Move file
			if err := MoveToS3(ctx, config.Bucket, config.AWS.S3.Bucket,
				job.Metadata.Path, job.Metadata.Key); err != nil {
				logger.Error(err, "Failed to move file to S3")
			}

			// Move thumbnail
			if job.Metadata.HasThumbnail {
				if err := MoveToS3(ctx, config.Bucket, config.AWS.S3.Bucket,
					job.Metadata.ThumbnailPath, job.Metadata.ThumbnailKey); err != nil {
					logger.Error(err, "Failed to move thumbnail to S3")
				}
			}

			// Remove job from active jobs after S3 upload
			activeJobs.Delete(job.ID)
		}()
	} else {
		// If no S3 configured, remove from active jobs immediately
		activeJobs.Delete(job.ID)
	}

	// Send webhook notification if configured
	if config.Webhook.URL != "" {
		go func() {
			if err := sendWebhookNotification(job); err != nil {
				logger.Error(err, "Failed to send webhook notification")
			} else {
				logger.Info("Successfully sent webhook notification")
			}
		}()
	}

	c.JSON(http.StatusOK, gin.H{
		"message": "File uploaded successfully",
		"jobId":   job.ID,
		"job":     job,
	})
}

func handleGetObject(c *gin.Context) {
	if err := VerifyPresignedURL(c); err != nil {
		writeS3Error(c, "SignatureDoesNotMatch", err.Error(), http.StatusForbidden)
		return
	}

	bucket := c.Param("bucket")
	if bucket != config.Bucket {
		writeS3Error(c, "NoSuchBucket", "The specified bucket does not exist", http.StatusNotFound)
		return
	}

	// URL decode the key after trimming prefix
	key, err := url.QueryUnescape(strings.TrimPrefix(c.Param("key"), "/"))
	if err != nil {
		writeS3Error(c, "InvalidArgument", "Invalid key encoding", http.StatusBadRequest)
		return
	}

	if key == "" {
		writeS3Error(c, "InvalidArgument", "Object key is required", http.StatusBadRequest)
		return
	}

	// Get file path or URL
	filePath, err := GetFilePath(c.Request.Context(), config.Bucket, config.AWS.S3.Bucket, key)
	if err != nil {
		writeS3Error(c, "NoSuchKey", "The specified key does not exist", http.StatusNotFound)
		return
	}

	// If it's an S3 URL, redirect to it
	if strings.HasPrefix(filePath, "http") {
		c.Redirect(http.StatusTemporaryRedirect, filePath)
		return
	}

	// Get file info for headers
	fileInfo, err := os.Stat(filePath)
	if err != nil {
		writeS3Error(c, "InternalError", "Error reading file", http.StatusInternalServerError)
		return
	}

	// Set S3-like headers
	c.Header("Content-Length", fmt.Sprintf("%d", fileInfo.Size()))
	c.Header("Last-Modified", fileInfo.ModTime().UTC().Format(http.TimeFormat))
	c.Header("ETag", fmt.Sprintf("\"%x\"", sha256.Sum256([]byte(key))))

	// Serve the file
	c.File(filePath)
}

func main() {
	r := gin.Default()

	// Serve static files
	r.Static("/static", "./static")
	r.LoadHTMLGlob("templates/*")

	// Public endpoints
	r.GET("/", handleHome)
	r.GET("/health", handleHealth)
	r.PUT("/:bucket/*key", handlePutObject)
	r.GET("/:bucket/*key", handleGetObject)
	r.GET("/status/:jobId", handleStatus)
	r.GET("/jobs", handleJobs)

	fmt.Printf("Server starting on http://%s:%d\n", config.Host, config.Port)
	if err := r.Run(fmt.Sprintf("%s:%d", config.Host, config.Port)); err != nil {
		log.Fatal(err)
	}
}
