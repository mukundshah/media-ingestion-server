package storage

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// StorageManager handles all path-related operations
type StorageManager struct {
	// Root directory for all storage operations
	rootDir string
}

// NewStorageManager creates a new storage manager instance
func NewStorageManager(rootDir string) *StorageManager {
	return &StorageManager{
		rootDir: rootDir,
	}
}

// PathInfo contains information about file paths
type PathInfo struct {
	// Original file info
	OriginalPath     string
	OriginalFilename string
	OriginalKey      string

	// Processed file info
	ProcessedPath     string
	ProcessedFilename string
	ProcessedKey      string

	// Thumbnail info
	ThumbnailPath     string
	ThumbnailFilename string
	ThumbnailKey      string

	// Common info
	JobID     string
	Extension string
	BaseName  string
	DirPath   string // The directory path part of the key (e.g., "foo/bar" for "foo/bar/baz.ext")
}

// GetPaths returns all paths for a given job and file
func (sm *StorageManager) GetPaths(jobID, key string) *PathInfo {
	// Split the key into directory and filename
	// Trim any leading slashes first
	key = strings.TrimPrefix(key, "/")
	dirPath := filepath.Dir(key)
	if dirPath == "." {
		dirPath = ""
	}
	filename := filepath.Base(key)

	// Extract base name and extension
	ext := strings.ToLower(filepath.Ext(filename))
	baseName := strings.TrimSuffix(filename, ext)

	// Create path info
	info := &PathInfo{
		JobID:     jobID,
		Extension: ext,
		BaseName:  baseName,
		DirPath:   dirPath,
	}

	// Set original paths
	info.OriginalFilename = fmt.Sprintf("%s_%s%s", jobID, baseName, ext)
	info.OriginalKey = filepath.Join(dirPath, info.OriginalFilename)
	info.OriginalPath = filepath.Join(sm.rootDir, info.OriginalKey)

	// Set thumbnail paths
	info.ThumbnailFilename = fmt.Sprintf("%s_%s_thumb.jpg", jobID, baseName)
	info.ThumbnailKey = filepath.Join(dirPath, info.ThumbnailFilename)
	info.ThumbnailPath = filepath.Join(sm.rootDir, info.ThumbnailKey)

	return info
}

// SetProcessedPaths sets the processed file paths based on dimensions and format
func (pi *PathInfo) SetProcessedPaths(width, height int, format string, quality int) {
	// For images
	if quality > 0 {
		pi.ProcessedFilename = fmt.Sprintf("%s_%s_s%dx%d_q%d.%s", pi.JobID, pi.BaseName, width, height, quality, format)
	} else {
		// For videos and other media
		pi.ProcessedFilename = fmt.Sprintf("%s_%s_%dx%d.%s", pi.JobID, pi.BaseName, width, height, format)
	}

	pi.ProcessedKey = filepath.Join(pi.DirPath, pi.ProcessedFilename)
	pi.ProcessedPath = filepath.Join(filepath.Dir(pi.OriginalPath), pi.ProcessedFilename)
}

// SetProcessedAudioPaths sets the processed file paths for audio files
func (pi *PathInfo) SetProcessedAudioPaths(bitrate, format string) {
	pi.ProcessedFilename = fmt.Sprintf("%s_%s_%s.%s", pi.JobID, pi.BaseName, bitrate, format)
	pi.ProcessedKey = filepath.Join(pi.DirPath, pi.ProcessedFilename)
	pi.ProcessedPath = filepath.Join(filepath.Dir(pi.OriginalPath), pi.ProcessedFilename)
}

// EnsureDirectories creates all necessary directories for the paths
func (pi *PathInfo) EnsureDirectories() error {
	dirs := []string{
		filepath.Dir(pi.OriginalPath),
	}

	if pi.ProcessedPath != "" {
		dirs = append(dirs, filepath.Dir(pi.ProcessedPath))
	}

	for _, dir := range dirs {
		if err := os.MkdirAll(dir, 0755); err != nil {
			return fmt.Errorf("failed to create directory %s: %v", dir, err)
		}
	}

	return nil
}
