package processor

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math"
	"mime/multipart"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"media-ingestion-server/internal/storage"

	"github.com/gabriel-vasile/mimetype"
)

// FileMetadata represents common metadata for all file types
type FileMetadata struct {
	Extension             string    `json:"extension"`                // e.g. ".mkv"
	FileName              string    `json:"file_name"`                // e.g. "sample_1280x720_surfing_with_audio"
	FileNameWithExtension string    `json:"file_name_with_extension"` // e.g. "sample_1280x720_surfing_with_audio.mkv"
	UploadedAt            time.Time `json:"uploaded_at"`
	ProcessedAt           time.Time `json:"processed_at"`
	HasThumbnail          bool      `json:"has_thumbnail"`
	ThumbnailPath         string    `json:"-"`         // Local filesystem path
	ThumbnailKey          string    `json:"thumbnail"` // S3 key as "thumbnail" in JSON
	WaveformData          []byte    `json:"waveform_data,omitempty"`

	// Common metadata fields
	Path              string  `json:"-"`    // Local filesystem path
	Key               string  `json:"path"` // S3 key as "path" in JSON
	Width             int     `json:"width,omitempty"`
	Height            int     `json:"height,omitempty"`
	Duration          float64 `json:"duration,omitempty"`
	Bitrate           int64   `json:"bitrate,omitempty"`
	Codec             string  `json:"codec,omitempty"`
	Format            string  `json:"format,omitempty"`
	FileSize          int64   `json:"file_size"`
	FileSizeFormatted string  `json:"file_size_formatted"`
	MIMEType          string  `json:"mime_type"`
	CreatedAt         string  `json:"created_at,omitempty"`

	// Document-specific metadata
	PageCount  int    `json:"page_count,omitempty"`
	Title      string `json:"title,omitempty"`
	Author     string `json:"author,omitempty"`
	ModifiedAt string `json:"modified_at,omitempty"`

	// Internal fields for processing
	originalPath string `json:"-"`
}

// ProcessorOptions defines settings for file processing
type ProcessorOptions struct {
	RawUpload     bool
	UploadDir     string
	VideoSettings VideoSettings
	AudioSettings AudioSettings
	ImageSettings ImageSettings
}

// VideoSettings defines video transcoding settings
type VideoSettings struct {
	Width        int
	Height       int
	VideoBitrate string
	VideoCodec   string
	AudioCodec   string
	AudioBitrate string
	Preset       string
	CRF          int
	Format       string
	MIMEType     string
}

// AudioSettings defines audio transcoding settings
type AudioSettings struct {
	Codec      string
	Bitrate    string
	Format     string
	SampleRate int
	Channels   int
	MIMEType   string
}

// ImageSettings defines image processing settings
type ImageSettings struct {
	MaxWidth      int    // Maximum width for processed images
	MaxHeight     int    // Maximum height for processed images
	Quality       int    // JPEG quality (1-100)
	Format        string // Output format (e.g., "jpg")
	StripMetadata bool   // Whether to strip EXIF and other metadata
	MIMEType      string // MIME type
}

// StreamProcessor handles streaming file processing
type StreamProcessor struct {
	job       *Job
	inputFile *multipart.FileHeader
	baseDir   string
	metadata  *FileMetadata
	pipelines []*ProcessingPipeline
	options   ProcessorOptions
	mu        sync.Mutex // Protects pipelines
}

// PipelineResult represents the result of a pipeline execution
type PipelineResult struct {
	Output string
	Error  error
}

// ProcessingPipeline represents a single processing pipeline
type ProcessingPipeline struct {
	cmd      *exec.Cmd
	output   string
	resultCh chan PipelineResult // Channel for async results
}

// AudioInfo holds analyzed audio information
type AudioInfo struct {
	Codec    string
	Bitrate  int64
	Duration float64
	Format   string
}

// ImageInfo holds analyzed image information
type ImageInfo struct {
	Width    int
	Height   int
	Format   string
	FileSize int64
	Quality  int // JPEG quality if available
}

// WaveformData represents the binary waveform data
type WaveformData struct {
	Data []byte `json:"data"`
}

// formatFileSize converts bytes to human readable string
func formatFileSize(size int64) string {
	const unit = 1024
	if size < unit {
		return fmt.Sprintf("%d B", size)
	}
	div, exp := int64(unit), 0
	for n := size / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %cB", float64(size)/float64(div), "KMGTPE"[exp])
}

func parseBitrate(s string) (int, error) {
	s = strings.TrimSpace(s)
	if len(s) < 2 {
		return 0, fmt.Errorf("invalid bitrate format: %s", s)
	}

	unit := strings.ToUpper(s[len(s)-1:])
	valueStr := s[:len(s)-1]

	// Handle possible decimal number
	value, err := strconv.ParseFloat(valueStr, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid numeric value in bitrate: %s", s)
	}

	var multiplier int
	switch unit {
	case "K":
		multiplier = 1000
	case "M":
		multiplier = 1000000
	default:
		return 0, fmt.Errorf("unsupported unit: %s", unit)
	}

	return int(value * float64(multiplier)), nil
}

// NewStreamProcessor creates a new stream processor instance
func NewStreamProcessor(job *Job, file *multipart.FileHeader, options ProcessorOptions) *StreamProcessor {
	// Create storage manager
	storageManager := storage.NewStorageManager(options.UploadDir)

	// Get paths for this job
	paths := storageManager.GetPaths(job.ID, job.Key)

	// Create metadata
	metadata := &FileMetadata{
		Extension:             paths.Extension,
		FileName:              paths.BaseName,
		FileNameWithExtension: file.Filename,
		UploadedAt:            time.Now(),
		HasThumbnail:          false,
		Path:                  paths.OriginalPath,
		Key:                   paths.OriginalKey,
		FileSize:              file.Size,
		FileSizeFormatted:     formatFileSize(file.Size),
		originalPath:          paths.OriginalPath, // Store original path for processing
	}

	return &StreamProcessor{
		job:       job,
		inputFile: file,
		baseDir:   options.UploadDir,
		metadata:  metadata,
		pipelines: make([]*ProcessingPipeline, 0),
		options:   options,
	}
}

// Process handles the file processing pipeline
func (p *StreamProcessor) Process(reader io.Reader) error {
	// Read first 512 bytes for MIME type detection
	headerBuf := make([]byte, 512)
	n, err := reader.Read(headerBuf)
	if err != nil && err != io.EOF {
		return fmt.Errorf("error reading file header: %v", err)
	}
	headerBuf = headerBuf[:n]

	// Detect MIME type using mimetype package
	mtype := mimetype.Detect(headerBuf)
	p.metadata.MIMEType = mtype.String()

	// Create a temporary file
	tmpFile, err := os.CreateTemp("", fmt.Sprintf("%s_*%s", p.job.ID, filepath.Ext(p.metadata.FileNameWithExtension)))
	if err != nil {
		return fmt.Errorf("error creating temporary file: %v", err)
	}
	defer os.Remove(tmpFile.Name()) // Clean up temp file when done

	// Write the header buffer to the temp file
	if _, err := tmpFile.Write(headerBuf); err != nil {
		return fmt.Errorf("error writing header to temp file: %v", err)
	}

	// Copy the rest of the data to the temp file
	if _, err := io.Copy(tmpFile, reader); err != nil {
		return fmt.Errorf("error writing to temp file: %v", err)
	}

	// Close and reopen the temp file to ensure all data is written
	tmpFile.Close()

	// Re-detect MIME type from the complete file
	mtype, err = mimetype.DetectFile(tmpFile.Name())
	if err != nil {
		return fmt.Errorf("error detecting file type: %v", err)
	}
	p.metadata.MIMEType = mtype.String()

	// Extract metadata from the temp file based on MIME type
	switch {
	case strings.HasPrefix(mtype.String(), "video/"):
		if err := p.buildMetadata("video", tmpFile.Name()); err != nil {
			log.Printf("Warning: error extracting video metadata: %v", err)
		}
	case strings.HasPrefix(mtype.String(), "audio/"):
		if err := p.buildMetadata("audio", tmpFile.Name()); err != nil {
			log.Printf("Warning: error extracting audio metadata: %v", err)
		}
	case strings.HasPrefix(mtype.String(), "image/"):
		if err := p.buildMetadata("image", tmpFile.Name()); err != nil {
			log.Printf("Warning: error extracting image metadata: %v", err)
		}
	case mtype.Is("application/pdf"):
		if err := p.extractPDFMetadata(tmpFile.Name()); err != nil {
			log.Printf("Warning: error extracting PDF metadata: %v", err)
		}
	}

	// Setup appropriate pipeline based on MIME type
	if err := p.setupPipelines(mtype); err != nil {
		return fmt.Errorf("error setting up pipelines: %v", err)
	}

	// Create a WaitGroup for pipeline execution
	var wg sync.WaitGroup
	errCh := make(chan error, len(p.pipelines))

	// Process the file through all pipelines concurrently
	for _, pipeline := range p.pipelines {
		wg.Add(1)
		go func(pl *ProcessingPipeline) {
			defer wg.Done()
			if err := p.runPipeline(pl, tmpFile.Name()); err != nil {
				errCh <- fmt.Errorf("pipeline failed: %v", err)
			}
		}(pipeline)
	}

	// Wait for all pipelines to complete
	wg.Wait()
	close(errCh)

	// Check for any errors
	for err := range errCh {
		return err // Return the first error encountered
	}

	// Update file sizes
	if err := p.updateFileSizes(); err != nil {
		log.Printf("Warning: error updating file sizes: %v", err)
	}

	// Extract metadata from processed files based on MIME type
	switch {
	case strings.HasPrefix(mtype.String(), "video/"):
		if err := p.buildMetadata("video", p.metadata.Path); err != nil {
			log.Printf("Warning: error extracting processed video metadata: %v", err)
		}
	case strings.HasPrefix(mtype.String(), "audio/"):
		if err := p.buildMetadata("audio", p.metadata.Path); err != nil {
			log.Printf("Warning: error extracting processed audio metadata: %v", err)
		}
	case strings.HasPrefix(mtype.String(), "image/"):
		if err := p.buildMetadata("image", p.metadata.Path); err != nil {
			log.Printf("Warning: error extracting processed image metadata: %v", err)
		}
	}

	// Clean up original file if processing was successful
	if p.metadata.Path != p.metadata.originalPath {
		os.Remove(p.metadata.originalPath)
	}

	p.metadata.ProcessedAt = time.Now()
	return nil
}

// GetMetadata returns the file metadata
func (p *StreamProcessor) GetMetadata() *FileMetadata {
	return p.metadata
}

// loggedCommand executes a command with logging and returns its output
func (p *StreamProcessor) loggedCommand(cmd *exec.Cmd) ([]byte, error) {
	// Log the command being executed
	log.Printf("[CMD] Running: %v", cmd.Args)

	// Execute the command
	output, err := cmd.CombinedOutput()

	// Log the result
	if err != nil {
		log.Printf("[CMD] Failed: %v\nOutput: %s", err, string(output))
	} else {
		log.Printf("[CMD] Success: %v", cmd.Args)
	}

	return output, err
}

func (p *StreamProcessor) addPipeline(pipeline *ProcessingPipeline) {
	p.mu.Lock()
	p.pipelines = append(p.pipelines, pipeline)
	p.mu.Unlock()
}

func (p *StreamProcessor) runPipeline(pipeline *ProcessingPipeline, inputPath string) error {
	// Replace pipe:0 with the actual file path in the command arguments
	for i, arg := range pipeline.cmd.Args {
		if arg == "pipe:0" {
			pipeline.cmd.Args[i] = inputPath
		}
	}

	// Create output directory if it doesn't exist
	outputDir := filepath.Dir(pipeline.output)
	if err := os.MkdirAll(outputDir, 0755); err != nil {
		return fmt.Errorf("error creating output directory: %v", err)
	}

	// Log the command being executed
	log.Printf("[CMD] Running: %v", pipeline.cmd.Args)

	// Set up command output pipes
	var stdoutBuf, stderrBuf bytes.Buffer
	pipeline.cmd.Stdout = &stdoutBuf
	pipeline.cmd.Stderr = &stderrBuf

	// Run the command
	err := pipeline.cmd.Run()

	// Log the result
	if err != nil {
		errOutput := stderrBuf.String()
		log.Printf("[CMD] Failed: %v\nOutput: %s", err, errOutput)

		// Try to remove the output file if it exists
		if _, statErr := os.Stat(pipeline.output); statErr == nil {
			os.Remove(pipeline.output)
		}

		// Check for specific error conditions and return appropriate errors
		switch {
		case strings.Contains(errOutput, "not found") || strings.Contains(err.Error(), "executable file not found"):
			return fmt.Errorf("required tool not found. Please ensure ffmpeg is installed")
		case strings.Contains(errOutput, "Invalid data found when processing input"):
			return fmt.Errorf("invalid media data: %v", err)
		case strings.Contains(errOutput, "Error while decoding stream"):
			return fmt.Errorf("media decoding error: %v", err)
		case strings.Contains(errOutput, "Permission Error"):
			return fmt.Errorf("permission denied: %v", err)
		case strings.Contains(errOutput, "No such file or directory"):
			return fmt.Errorf("input file not found: %v", err)
		case strings.Contains(errOutput, "Unknown encoder"):
			return fmt.Errorf("required codec not available: %v", err)
		case strings.Contains(errOutput, "Error opening filters"):
			return fmt.Errorf("filter error: %v", err)
		case strings.Contains(errOutput, "Error"):
			return fmt.Errorf("processing error: %v - %s", err, errOutput)
		default:
			return fmt.Errorf("pipeline failed: %v - %s", err, errOutput)
		}
	}

	log.Printf("[CMD] Success: %v", pipeline.cmd.Args)

	// Verify the output file exists and is not empty
	if info, err := os.Stat(pipeline.output); err != nil {
		return fmt.Errorf("output file not created: %v", err)
	} else if info.Size() == 0 {
		os.Remove(pipeline.output)
		return fmt.Errorf("output file is empty")
	}

	return nil
}

func (p *StreamProcessor) setupPipelines(mtype *mimetype.MIME) error {
	// First check if we should process this file type
	switch {
	case strings.HasPrefix(mtype.String(), "image/"):
		p.setupImagePipeline()
	case strings.HasPrefix(mtype.String(), "video/"):
		p.setupVideoPipeline()
	case strings.HasPrefix(mtype.String(), "audio/"):
		p.setupAudioPipeline()
	case mtype.Is("application/pdf"):
		p.setupPDFPipeline()
	}

	return nil
}

func (p *StreamProcessor) updateFileSizes() error {
	if p.metadata.Path != "" {
		if info, err := os.Stat(p.metadata.Path); err == nil {
			p.metadata.FileSize = info.Size()
			p.metadata.FileSizeFormatted = formatFileSize(info.Size())
		}
	}
	return nil
}

// ffprobeData represents the common structure returned by ffprobe
type ffprobeData struct {
	Streams []struct {
		CodecType string  `json:"codec_type"`
		CodecName string  `json:"codec_name"`
		Width     int     `json:"width,omitempty"`
		Height    int     `json:"height,omitempty"`
		Duration  float64 `json:"duration,string,omitempty"`
		BitRate   string  `json:"bit_rate,omitempty"`
	} `json:"streams"`
	Format struct {
		Filename   string            `json:"filename"`
		FormatName string            `json:"format_name"`
		Duration   string            `json:"duration"`
		Size       string            `json:"size"`
		BitRate    string            `json:"bit_rate"`
		Tags       map[string]string `json:"tags,omitempty"`
	} `json:"format"`
}

// buildMetadata extracts common media information from ffprobe data
func (p *StreamProcessor) buildMetadata(mediaType string, path string) error {
	cmd := exec.Command("ffprobe",
		"-v", "quiet",
		"-print_format", "json",
		"-show_format",
		"-show_streams",
		path)

	output, err := p.loggedCommand(cmd)
	if err != nil {
		return fmt.Errorf("ffprobe failed: %v", err)
	}

	var data ffprobeData
	if err := json.Unmarshal(output, &data); err != nil {
		return fmt.Errorf("error parsing ffprobe output: %v", err)
	}

	// Find the relevant stream
	var videoStream, audioStream *struct {
		CodecType string  `json:"codec_type"`
		CodecName string  `json:"codec_name"`
		Width     int     `json:"width,omitempty"`
		Height    int     `json:"height,omitempty"`
		Duration  float64 `json:"duration,string,omitempty"`
		BitRate   string  `json:"bit_rate,omitempty"`
	}

	for i := range data.Streams {
		stream := &data.Streams[i]
		switch stream.CodecType {
		case "video":
			videoStream = stream
		case "audio":
			audioStream = stream
		}
	}

	// Extract format information
	if data.Format.Duration != "" && mediaType != "image" {
		if duration, err := strconv.ParseFloat(data.Format.Duration, 64); err == nil {
			if mediaType == "video" {
				p.metadata.Duration = duration
			}
		}
	}
	if data.Format.BitRate != "" && mediaType != "image" {
		if bitrate, err := strconv.ParseInt(data.Format.BitRate, 10, 64); err == nil {
			if mediaType == "video" {
				p.metadata.Bitrate = bitrate
			}
		}
	}
	if data.Format.Tags != nil {
		if created, ok := data.Format.Tags["creation_time"]; ok {
			if mediaType == "video" {
				p.metadata.CreatedAt = created
			}
		}
	}

	switch mediaType {
	case "video":
		if videoStream != nil {
			p.metadata.Width = videoStream.Width
			p.metadata.Height = videoStream.Height
			p.metadata.Codec = videoStream.CodecName
		}
	case "image":
		if videoStream != nil {
			p.metadata.Width = videoStream.Width
			p.metadata.Height = videoStream.Height
		}
	case "audio":
		if audioStream != nil {
			p.metadata.Codec = audioStream.CodecName
		}
	}

	return nil
}

func (p *StreamProcessor) shouldProcessVideo() bool {
	// Always process if not MP4
	if p.metadata.MIMEType != p.options.VideoSettings.MIMEType {
		return true
	}

	// Process if dimensions are too large
	if p.metadata.Width > p.options.VideoSettings.Width || p.metadata.Height > p.options.VideoSettings.Height {
		return true
	}

	parsedBitrate, err := parseBitrate(p.options.VideoSettings.VideoBitrate)
	if err != nil {
		log.Printf("Error parsing bitrate: %v", err)
		return false
	}

	// Process if bitrate is too high (> 2.5Mbps)
	if p.metadata.Bitrate > int64(parsedBitrate) {
		return true
	}

	return false
}

func (p *StreamProcessor) calculateVideoDimensions(width, height int) (int, int) {
	targetWidth := p.options.VideoSettings.Width
	targetHeight := p.options.VideoSettings.Height

	// If input is smaller than target in both dimensions, keep original size
	if width <= targetWidth && height <= targetHeight {
		// Ensure even dimensions
		width = width - (width % 2)
		height = height - (height % 2)
		return width, height
	}

	// Calculate aspect ratio preserving dimensions
	aspect := float64(width) / float64(height)
	if aspect > float64(targetWidth)/float64(targetHeight) {
		// Width limited
		newWidth := targetWidth - (targetWidth % 2) // Ensure even width
		newHeight := int(float64(newWidth) / aspect)
		newHeight = newHeight - (newHeight % 2) // Ensure even height
		return newWidth, newHeight
	}
	// Height limited
	newHeight := targetHeight - (targetHeight % 2) // Ensure even height
	newWidth := int(float64(newHeight) * aspect)
	newWidth = newWidth - (newWidth % 2) // Ensure even width
	return newWidth, newHeight
}

func (p *StreamProcessor) setupVideoPipeline() {
	// Create storage manager
	storageManager := storage.NewStorageManager(p.baseDir)
	paths := storageManager.GetPaths(p.job.ID, p.job.Key)

	// Generate thumbnail
	thumbnailCmd := exec.Command("ffmpeg",
		"-i", "pipe:0", // Will be replaced with temp file path in runPipeline
		"-ss", "00:00:01.000",
		"-vf", "scale=320:-1",
		"-vframes", "1",
		"-f", "image2",
		paths.ThumbnailPath)

	pipeline := &ProcessingPipeline{
		cmd:      thumbnailCmd,
		output:   paths.ThumbnailPath,
		resultCh: make(chan PipelineResult, 1),
	}
	p.addPipeline(pipeline)

	p.metadata.HasThumbnail = true
	p.metadata.ThumbnailPath = paths.ThumbnailPath
	p.metadata.ThumbnailKey = paths.ThumbnailKey

	if p.options.RawUpload || !p.shouldProcessVideo() {
		log.Printf("Video is already optimized or raw upload requested, skipping processing")
		return
	}

	// Calculate target dimensions
	width, height := p.calculateVideoDimensions(p.metadata.Width, p.metadata.Height)

	// Set processed paths
	paths.SetProcessedPaths(p.options.VideoSettings.Width, p.options.VideoSettings.Height, p.options.VideoSettings.Format, 0)

	// Build ffmpeg filter string
	filters := []string{
		fmt.Sprintf("scale=%d:%d", width, height),
	}

	processedCmd := exec.Command("ffmpeg",
		"-i", "pipe:0", // Will be replaced with temp file path in runPipeline
		"-c:v", p.options.VideoSettings.VideoCodec,
		"-crf", strconv.Itoa(p.options.VideoSettings.CRF),
		"-preset", p.options.VideoSettings.Preset,
		"-vf", strings.Join(filters, ","),
		"-c:a", p.options.VideoSettings.AudioCodec,
		"-b:a", p.options.VideoSettings.AudioBitrate,
		"-b:v", p.options.VideoSettings.VideoBitrate,
		"-movflags", "+faststart",
		"-y",
		paths.ProcessedPath)

	pipeline = &ProcessingPipeline{
		cmd:      processedCmd,
		output:   paths.ProcessedPath,
		resultCh: make(chan PipelineResult, 1),
	}
	p.addPipeline(pipeline)

	p.metadata.Path = paths.ProcessedPath
	p.metadata.Key = paths.ProcessedKey
	p.metadata.MIMEType = p.options.VideoSettings.MIMEType
}

func (p *StreamProcessor) shouldProcessImage() bool {
	// Always process if not a supported image format
	if p.metadata.MIMEType != p.options.ImageSettings.MIMEType {
		return true
	}

	// Process if dimensions exceed max dimensions
	if p.metadata.Width > p.options.ImageSettings.MaxWidth || p.metadata.Height > p.options.ImageSettings.MaxHeight {
		return true
	}

	// Process if file is too large (>5MB)
	if p.metadata.FileSize > 5*1024*1024 {
		return true
	}

	return false
}

func (p *StreamProcessor) calculateImageDimensions(width, height int) (int, int) {
	targetWidth := p.options.ImageSettings.MaxWidth
	targetHeight := p.options.ImageSettings.MaxHeight

	// If input is smaller than target in both dimensions, keep original size
	if width <= targetWidth && height <= targetHeight {
		return width, height
	}

	// Calculate aspect ratio preserving dimensions
	aspect := float64(width) / float64(height)
	if aspect > float64(targetWidth)/float64(targetHeight) {
		// Width limited
		return targetWidth, int(float64(targetWidth) / aspect)
	}
	// Height limited
	return int(float64(targetHeight) * aspect), targetHeight
}

func (p *StreamProcessor) setupImagePipeline() {
	// Create storage manager
	storageManager := storage.NewStorageManager(p.baseDir)
	paths := storageManager.GetPaths(p.job.ID, p.job.Key)

	// Always generate thumbnail
	thumbnailCmd := exec.Command("ffmpeg",
		"-i", "pipe:0",
		"-vf", "scale=320:-1",
		"-frames:v", "1",
		"-q:v", "2",
		paths.ThumbnailPath)

	pipeline := &ProcessingPipeline{
		cmd:      thumbnailCmd,
		output:   paths.ThumbnailPath,
		resultCh: make(chan PipelineResult, 1),
	}
	p.addPipeline(pipeline)

	p.metadata.HasThumbnail = true
	p.metadata.ThumbnailPath = paths.ThumbnailPath
	p.metadata.ThumbnailKey = paths.ThumbnailKey

	if p.options.RawUpload || !p.shouldProcessImage() {
		log.Printf("Image is already optimized or raw upload requested, skipping processing")
		return
	}

	// Calculate target dimensions while maintaining aspect ratio
	width, height := p.calculateImageDimensions(p.metadata.Width, p.metadata.Height)

	// Set processed paths
	paths.SetProcessedPaths(p.options.ImageSettings.MaxWidth, p.options.ImageSettings.MaxHeight, p.options.ImageSettings.Format, p.options.ImageSettings.Quality)

	// Build ffmpeg filter string
	filters := []string{
		fmt.Sprintf("scale=%d:%d", width, height),
	}

	// Add metadata stripping if requested
	if p.options.ImageSettings.StripMetadata {
		filters = append(filters, "setpts=PTS-STARTPTS")
	}

	previewCmd := exec.Command("ffmpeg",
		"-i", "pipe:0",
		"-vf", strings.Join(filters, ","),
		"-frames:v", "1",
		"-q:v", strconv.Itoa(int(float64(31)*(1-float64(p.options.ImageSettings.Quality)/100.0))), // Convert quality 1-100 to ffmpeg's 2-31 (inverted)
		paths.ProcessedPath)

	pipeline = &ProcessingPipeline{
		cmd:      previewCmd,
		output:   paths.ProcessedPath,
		resultCh: make(chan PipelineResult, 1),
	}
	p.addPipeline(pipeline)

	p.metadata.Path = paths.ProcessedPath
	p.metadata.Key = paths.ProcessedKey
	p.metadata.MIMEType = p.options.ImageSettings.MIMEType
}

func (p *StreamProcessor) shouldProcessAudio() bool {
	// Always process if not MP3
	if p.metadata.MIMEType != p.options.AudioSettings.MIMEType {
		return true
	}

	parsedBitrate, err := parseBitrate(p.options.AudioSettings.Bitrate)
	if err != nil {
		log.Printf("Error parsing bitrate: %v", err)
		return false
	}

	// Process if bitrate is too high
	if p.metadata.Bitrate > int64(parsedBitrate) {
		return true
	}

	// Process if sample rate is not standard (44.1kHz)
	if p.metadata.Format != "44100" {
		return true
	}

	return false
}

// generateWaveformData extracts waveform data from audio file by sampling audio data
func (p *StreamProcessor) generateWaveformData() error {
	// Extract audio samples at a low sample rate to get 200 data points
	// We'll sample the entire audio duration and then downsample to 200 points
	cmd := exec.Command("ffmpeg",
		"-i", p.metadata.originalPath,
		"-f", "f32le", // 32-bit float samples (more efficient than f64le)
		"-ac", "1", // mono
		"-ar", "8000", // reasonable sample rate for processing
		"pipe:1")

	// Log the command
	log.Printf("[CMD] Running: %v", cmd.Args)

	// Run the command and capture output
	output, err := cmd.Output()
	if err != nil {
		if exitErr, ok := err.(*exec.ExitError); ok {
			log.Printf("[CMD] Failed: %v\nStderr: %s", err, string(exitErr.Stderr))
		}
		return fmt.Errorf("error generating waveform: %v", err)
	}

	if len(output) == 0 {
		return fmt.Errorf("no audio data generated")
	}

	// Convert binary data to float32 samples
	sampleCount := len(output) / 4 // 4 bytes per float32
	if sampleCount == 0 {
		return fmt.Errorf("insufficient audio data")
	}

	samples := make([]float32, sampleCount)
	buf := bytes.NewReader(output)
	err = binary.Read(buf, binary.LittleEndian, samples)
	if err != nil {
		return fmt.Errorf("error reading audio samples: %v", err)
	}

	log.Printf("Extracted %d audio samples", sampleCount)

	// Downsample to exactly 200 points by taking chunks and finding RMS (Root Mean Square)
	waveformData := make([]byte, 200)
	chunkSize := sampleCount / 200

	if chunkSize == 0 {
		// If we have fewer than 200 samples, pad or interpolate
		chunkSize = 1
	}

	var maxRMS float32 = 0
	rmsValues := make([]float32, 200)

	// Calculate RMS for each chunk
	for i := 0; i < 200; i++ {
		startIdx := i * chunkSize
		endIdx := startIdx + chunkSize

		// Handle edge case for last chunk
		if i == 199 || endIdx > sampleCount {
			endIdx = sampleCount
		}

		if startIdx >= sampleCount {
			rmsValues[i] = 0
			continue
		}

		// Calculate RMS (Root Mean Square) for this chunk
		var sumSquares float32 = 0
		count := endIdx - startIdx

		for j := startIdx; j < endIdx; j++ {
			sumSquares += samples[j] * samples[j]
		}

		if count > 0 {
			rmsValues[i] = float32(math.Sqrt(float64(sumSquares / float32(count))))
		} else {
			rmsValues[i] = 0
		}

		// Track maximum RMS for normalization
		if rmsValues[i] > maxRMS {
			maxRMS = rmsValues[i]
		}
	}

	// Normalize RMS values to 0-255 range
	if maxRMS == 0 {
		// Handle silence case
		for i := range waveformData {
			waveformData[i] = 0
		}
		log.Printf("Audio appears to be silent")
	} else {
		for i, rms := range rmsValues {
			// Normalize to 0-255 range
			normalized := rms / maxRMS
			waveformData[i] = byte(normalized * 255)
		}
	}

	// Log statistics about the final waveform data
	var minByte, maxByte byte = 255, 0
	var sumByte uint64 = 0
	nonZeroCount := 0

	for _, b := range waveformData {
		if b < minByte {
			minByte = b
		}
		if b > maxByte {
			maxByte = b
		}
		sumByte += uint64(b)
		if b > 0 {
			nonZeroCount++
		}
	}

	avgByte := float64(sumByte) / float64(len(waveformData))
	log.Printf("Waveform stats - Min: %d, Max: %d, Avg: %.2f, NonZero: %d/200, MaxRMS: %.6f",
		minByte, maxByte, avgByte, nonZeroCount, maxRMS)

	// Store the processed waveform data
	p.metadata.WaveformData = waveformData

	return nil
}

func (p *StreamProcessor) setupAudioPipeline() {
	// Create storage manager
	storageManager := storage.NewStorageManager(p.baseDir)
	paths := storageManager.GetPaths(p.job.ID, p.job.Key)

	// Generate waveform data
	p.generateWaveformData()

	// Skip processing if audio is already optimized and raw upload requested
	if p.options.RawUpload || !p.shouldProcessAudio() {
		log.Printf("Audio is already optimized or raw upload requested, skipping processing")
		return
	}

	// Set processed paths
	paths.SetProcessedAudioPaths(p.options.AudioSettings.Bitrate, p.options.AudioSettings.Format)

	// Transcode audio to standard format
	processedCmd := exec.Command("ffmpeg",
		"-i", "pipe:0",
		"-c:a", p.options.AudioSettings.Codec,
		"-b:a", p.options.AudioSettings.Bitrate,
		"-ar", strconv.Itoa(p.options.AudioSettings.SampleRate), // Set standard sample rate
		"-ac", strconv.Itoa(p.options.AudioSettings.Channels), // Convert to mono
		"-af", "aresample=resampler=soxr", // Use high quality resampler
		"-y",
		paths.ProcessedPath)

	pipeline := &ProcessingPipeline{
		cmd:      processedCmd,
		output:   paths.ProcessedPath,
		resultCh: make(chan PipelineResult, 1),
	}
	p.addPipeline(pipeline)

	p.metadata.Path = paths.ProcessedPath
	p.metadata.Key = paths.ProcessedKey
	p.metadata.MIMEType = p.options.AudioSettings.MIMEType
}

func (p *StreamProcessor) extractPDFMetadata(path string) error {
	cmd := exec.Command("pdfinfo", path)

	output, err := p.loggedCommand(cmd)
	if err != nil {
		return fmt.Errorf("error extracting PDF metadata: %v", err)
	}

	lines := strings.Split(string(output), "\n")
	for _, line := range lines {
		parts := strings.SplitN(line, ":", 2)
		if len(parts) != 2 {
			continue
		}
		key := strings.TrimSpace(parts[0])
		value := strings.TrimSpace(parts[1])

		switch key {
		case "Pages":
			fmt.Sscanf(value, "%d", &p.metadata.PageCount)
		case "Title":
			p.metadata.Title = value
		case "Author":
			p.metadata.Author = value
		case "CreationDate":
			p.metadata.CreatedAt = value
		case "ModDate":
			p.metadata.ModifiedAt = value
		}
	}

	return nil
}

func (p *StreamProcessor) setupPDFPipeline() {
	// Create storage manager
	storageManager := storage.NewStorageManager(p.baseDir)
	paths := storageManager.GetPaths(p.job.ID, p.job.Key)

	// Generate thumbnail
	thumbnailCmd := exec.Command("pdftoppm",
		"-jpeg",   // Output in JPEG format
		"-f", "1", // First page
		"-l", "1", // Last page (same as first)
		"-scale-to", "320", // Scale to width, maintain aspect ratio
		"-singlefile", // Output single file
		"-r", "72",    // Resolution in DPI
		"-aa", "yes", // Enable anti-aliasing
		"-aaVector", "yes", // Enable vector anti-aliasing
		"pipe:0", // Input file
		strings.TrimSuffix(paths.ThumbnailPath, ".jpg")) // Output file prefix

	pipeline := &ProcessingPipeline{
		cmd:      thumbnailCmd,
		output:   paths.ThumbnailPath,
		resultCh: make(chan PipelineResult, 1),
	}
	p.addPipeline(pipeline)

	p.metadata.HasThumbnail = true
	p.metadata.ThumbnailPath = paths.ThumbnailPath
	p.metadata.ThumbnailKey = paths.ThumbnailKey
}
