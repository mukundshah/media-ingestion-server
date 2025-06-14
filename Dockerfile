# Build stage
FROM golang:1.24-alpine AS builder

# Install build dependencies
RUN apk add --no-cache build-base

# Set working directory
WORKDIR /app

# Copy Go module files
COPY go.mod go.sum ./

# Download Go dependencies
RUN go mod download

# Copy the rest of the application
COPY . .

# Build the application with security flags
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -ldflags="-w -s" -o server


# Runtime stage
FROM alpine:3.19 as runner

# Install runtime dependencies
RUN apk add --no-cache \
    ffmpeg \
    poppler-utils \
    ca-certificates \
    curl \
    # Create a non-root user
    && adduser -S -u 1001 -G root appuser

# Set working directory
WORKDIR /app

# Create necessary directories with proper permissions
RUN mkdir -p uploads/originals uploads/thumbnails uploads/previews \
    && chown -R appuser:root /app \
    && chmod -R g+w /app

# Copy the binary from builder stage
COPY --from=builder /app/server .

# Copy static files and templates
COPY --from=builder /app/templates ./templates
COPY --from=builder /app/static ./static

# Set proper permissions
RUN chown -R appuser:root /app \
    && chmod -R g+w /app

# Switch to non-root user
USER appuser

# Expose the server port
EXPOSE 8080

# Set environment variables
ENV GIN_MODE=release \
    PATH="/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin" \
    LANG=C.UTF-8 \
    LC_ALL=C.UTF-8

# Health check
HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
    CMD curl -f http://localhost:8080/health || exit 1

# Run the server
CMD ["./server"]
