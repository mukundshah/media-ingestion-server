# Media Ingestion Server

A high-performance media ingestion server written in Go that handles file uploads, processing, and storage. It supports local storage and S3-compatible object storage.

## Features

- File upload support via multipart/form-data and direct S3-compatible PUT requests
- Automatic media processing:
  - Video transcoding with configurable settings
  - Audio transcoding and format conversion
  - Image resizing and optimization
  - Thumbnail generation for videos and images
- Storage options:
  - Local filesystem storage
  - S3-compatible object storage (e.g., MinIO, AWS S3)
- Job tracking:
  - In-memory tracking of active jobs
  - Job status API endpoints
  - Webhook notifications for job completion
- AWS S3 compatibility:
  - S3-compatible API endpoints
  - Presigned URL support
  - AWS Signature V4 authentication

## Requirements

- Go 1.21 or later
- FFmpeg for video/audio processing
- ImageMagick for image processing

## Installation

1. Clone the repository:

```bash
git clone https://github.com/yourusername/media-ingestion-server.git
cd media-ingestion-server
```

2. Install dependencies:

```bash
go mod download
```

3. Install required system packages:

```bash
# For Ubuntu/Debian
sudo apt-get update
sudo apt-get install ffmpeg imagemagick

# For macOS
brew install ffmpeg imagemagick
```

## Configuration

Copy the example configuration file and modify it according to your needs:

```bash
cp config.example.yaml config.yaml
```

Key configuration options:

- `server`: HTTP server settings
- `aws.s3`: S3 storage configuration
- `transcoding`: Media processing settings
- `webhook`: Webhook notification settings
- `directories`: Storage directory paths

## Running the Server

1. Start the server:

```bash
go run cmd/server/main.go
```

2. For development with hot reload:

```bash
make dev
```

## API Endpoints

### Upload Endpoints

- `PUT /{bucket}/{key}` - Upload file using S3-compatible API
- `GET /{bucket}/{key}` - Download file using S3-compatible API

### Job Management

- `GET /status/{jobId}` - Get job status
- `GET /jobs` - List active jobs

## Job Status

Jobs can be in one of the following states:

- `pending`: Job is queued for processing
- `processing`: File is being processed
- `completed`: Processing finished successfully
- `failed`: Processing failed with an error

## Storage Management

Files are initially stored in the local filesystem. If S3 storage is configured, files are automatically moved to S3 after processing.

## Development

### Running Tests

```bash
make test
```

### Building

```bash
make build
```

### Docker

Build and run with Docker:

```bash
docker build -t media-ingestion-server .
docker run -p 8080:8080 media-ingestion-server
```

Or use docker-compose:

```bash
docker-compose up
```

## License

This project is licensed under the MIT License - see the LICENSE file for details.
