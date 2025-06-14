package config

import (
	"crypto/sha256"
	"encoding/hex"
	"log"
	"net"
	"os"
	"strings"
	"time"

	"github.com/spf13/viper"
)

type Config struct {
	Server      ServerConfig
	CORS        CORSConfig
	AWS         AWSConfig
	Sentry      SentryConfig
	Redis       RedisConfig
	Logging     LoggingConfig
	Transcoding TranscodingConfig
	Webhook     WebhookConfig
	Directories DirectoriesConfig

	Name        string `mapstructure:"name"`
	Environment string `mapstructure:"environment"`
	Host        string `mapstructure:"host"`
	Port        int    `mapstructure:"port"`
	Username    string `mapstructure:"username"`
	Password    string `mapstructure:"password"`
	Bucket      string `mapstructure:"bucket"`
}

type ServerConfig struct {
	Name       string
	Env        string
	Host       string
	Port       int
	InstanceID string `mapstructure:"instance_id"`
	Username   string `mapstructure:"username"`
	Password   string `mapstructure:"password"`
}

type CORSConfig struct {
	AllowedOrigins   []string `mapstructure:"allowed_origins"`
	AllowedMethods   []string `mapstructure:"allowed_methods"`
	AllowedHeaders   []string `mapstructure:"allowed_headers"`
	AllowCredentials bool     `mapstructure:"allow_credentials"`
}

type AWSConfig struct {
	S3 S3Config `mapstructure:"s3"`
}

type S3Config struct {
	Enabled            bool          `mapstructure:"enabled"`
	AccessKeyID        string        `mapstructure:"access_key_id"`
	SecretAccessKey    string        `mapstructure:"secret_access_key"`
	Region             string        `mapstructure:"region"`
	Bucket             string        `mapstructure:"bucket"`
	PresignedURLExpiry time.Duration `mapstructure:"presigned_url_expiry"`
	CustomDomain       string        `mapstructure:"custom_domain"`
	EndpointURL        string        `mapstructure:"endpoint_url"`
	Prefix             string        `mapstructure:"prefix"`
	UseSSL             bool          `mapstructure:"use_ssl"`
}

type SentryConfig struct {
	DSN                string  `mapstructure:"dsn"`
	Environment        string  `mapstructure:"environment"`
	TracesSampleRate   float64 `mapstructure:"traces_sample_rate"`
	ProfilesSampleRate float64 `mapstructure:"profiles_sample_rate"`
}

type RedisConfig struct {
	Host         string        `mapstructure:"host"`
	Port         int           `mapstructure:"port"`
	Password     string        `mapstructure:"password"`
	DB           int           `mapstructure:"db"`
	PoolSize     int           `mapstructure:"pool_size"`
	MinIdle      int           `mapstructure:"min_idle"`
	MaxRetries   int           `mapstructure:"max_retries"`
	DialTimeout  time.Duration `mapstructure:"dial_timeout"`
	ReadTimeout  time.Duration `mapstructure:"read_timeout"`
	WriteTimeout time.Duration `mapstructure:"write_timeout"`
	TLS          bool          `mapstructure:"tls"`
}

type LoggingConfig struct {
	Level string `mapstructure:"level"`
}

type TranscodingConfig struct {
	Video VideoConfig `mapstructure:"video"`
	Audio AudioConfig `mapstructure:"audio"`
	Image ImageConfig `mapstructure:"image"`
}

type VideoConfig struct {
	Width        int    `mapstructure:"width"`
	Height       int    `mapstructure:"height"`
	VideoBitrate string `mapstructure:"video_bitrate"`
	VideoCodec   string `mapstructure:"video_codec"`
	AudioCodec   string `mapstructure:"audio_codec"`
	AudioBitrate string `mapstructure:"audio_bitrate"`
	Preset       string `mapstructure:"preset"`
	CRF          int    `mapstructure:"crf"`
	Format       string `mapstructure:"format"`
	MIMEType     string `mapstructure:"mime_type"`
}

type AudioConfig struct {
	Codec      string `mapstructure:"codec"`
	Bitrate    string `mapstructure:"bitrate"`
	Format     string `mapstructure:"format"`
	SampleRate int    `mapstructure:"sample_rate"`
	Channels   int    `mapstructure:"channels"`
	MIMEType   string `mapstructure:"mime_type"`
}

type ImageConfig struct {
	MaxWidth      int    `mapstructure:"max_width"`
	MaxHeight     int    `mapstructure:"max_height"`
	Quality       int    `mapstructure:"quality"`
	Format        string `mapstructure:"format"`
	StripMetadata bool   `mapstructure:"strip_metadata"`
	MIMEType      string `mapstructure:"mime_type"`
}

type WebhookConfig struct {
	URL    string `mapstructure:"url"`
	Secret string `mapstructure:"secret"`
}

type DirectoriesConfig struct {
	Uploads    string `mapstructure:"uploads"`
	Processed  string `mapstructure:"processed"`
	Thumbnails string `mapstructure:"thumbnails"`
	Originals  string `mapstructure:"originals"`
}

// Package-level configuration variables
var (
	Server      ServerConfig
	CORS        CORSConfig
	AWS         AWSConfig
	Sentry      SentryConfig
	Redis       RedisConfig
	Logging     LoggingConfig
	Transcoding TranscodingConfig
	Webhook     WebhookConfig
	Directories DirectoriesConfig
	Name        string
	Environment string
	Host        string
	Port        int
	Username    string
	Password    string
	Bucket      string
)

// init loads the configuration when the package is imported
func init() {
	cfg, err := load()
	if err != nil {
		log.Fatalf("Failed to load config: %v", err)
	}

	// Initialize package-level variables
	Server = cfg.Server
	CORS = cfg.CORS
	AWS = cfg.AWS
	Sentry = cfg.Sentry
	Redis = cfg.Redis
	Logging = cfg.Logging
	Webhook = cfg.Webhook
	Transcoding = cfg.Transcoding
	Directories = cfg.Directories
	Name = cfg.Name
	Environment = cfg.Environment
	Host = cfg.Host
	Port = cfg.Port
	Username = cfg.Username
	Password = cfg.Password
	Bucket = cfg.Bucket
}

// getMachineID returns the machine ID from /etc/machine-id on Linux systems
func getMachineID() string {
	if data, err := os.ReadFile("/etc/machine-id"); err == nil {
		return strings.TrimSpace(string(data))
	}
	return ""
}

// getMACAddress returns the first non-loopback MAC address
func getMACAddress() string {
	interfaces, err := net.Interfaces()
	if err != nil {
		return ""
	}

	for _, i := range interfaces {
		if i.Flags&net.FlagUp != 0 && !strings.HasPrefix(i.Name, "lo") {
			return i.HardwareAddr.String()
		}
	}
	return ""
}

// generateInstanceID generates a unique instance ID based on hardware identifiers
func generateInstanceID() (string, error) {
	// Get hostname
	hostname, err := os.Hostname()
	if err != nil {
		hostname = "unknown"
	}

	// Get machine ID (Linux systems)
	machineID := getMachineID()

	// Get MAC address
	macAddr := getMACAddress()

	// Combine all identifiers
	identifiers := []string{
		hostname,
		machineID,
		macAddr,
	}

	// Create a hash of all identifiers
	hasher := sha256.New()
	hasher.Write([]byte(strings.Join(identifiers, "|")))
	hash := hex.EncodeToString(hasher.Sum(nil))

	// Use first 16 characters of the hash
	instanceID := hash[:36]

	return instanceID, nil
}

// normalizeLogLevel converts the logging level to lowercase for case-insensitive comparison
func normalizeLogLevel(level string) string {
	return strings.ToUpper(strings.TrimSpace(level))
}

// load loads the configuration from config files and environment variables
func load() (*Config, error) {
	v := viper.New()

	// Set default config path to root directory
	v.AddConfigPath(".")
	v.SetConfigName("config")
	v.SetConfigType("yaml")

	// Read main config file
	if err := v.ReadInConfig(); err != nil {
		if _, ok := err.(viper.ConfigFileNotFoundError); !ok {
			return nil, err
		}
		log.Printf("No config file found, using environment variables")
	}

	// Try to read local config file as override
	v.SetConfigName("config.local")
	if err := v.MergeInConfig(); err != nil {
		if _, ok := err.(viper.ConfigFileNotFoundError); !ok {
			return nil, err
		}
		log.Printf("No local config file found, using only main config")
	}

	// Environment variables take precedence
	v.AutomaticEnv()

	v.SetEnvKeyReplacer(strings.NewReplacer(".", "__"))

	v.BindEnv("name", "NAME")
	v.BindEnv("environment", "ENVIRONMENT")
	v.BindEnv("host", "HOST")
	v.BindEnv("port", "PORT")
	v.BindEnv("username", "USERNAME")
	v.BindEnv("password", "PASSWORD")
	v.BindEnv("bucket", "BUCKET")

	v.BindEnv("server.name", "SERVER_NAME")
	v.BindEnv("server.env", "SERVER_ENV")
	v.BindEnv("server.host", "SERVER_HOST")
	v.BindEnv("server.port", "SERVER_PORT")
	v.BindEnv("server.instance_id", "SERVER_INSTANCE_ID")
	v.BindEnv("server.username", "SERVER_USERNAME")
	v.BindEnv("server.password", "SERVER_PASSWORD")

	v.BindEnv("transcoding.video.width", "TRANSCODING_VIDEO_WIDTH")
	v.BindEnv("transcoding.video.height", "TRANSCODING_VIDEO_HEIGHT")
	v.BindEnv("transcoding.video.video_bitrate", "TRANSCODING_VIDEO_BITRATE")
	v.BindEnv("transcoding.video.video_codec", "TRANSCODING_VIDEO_CODEC")
	v.BindEnv("transcoding.video.audio_codec", "TRANSCODING_AUDIO_CODEC")
	v.BindEnv("transcoding.video.audio_bitrate", "TRANSCODING_AUDIO_BITRATE")
	v.BindEnv("transcoding.video.preset", "TRANSCODING_VIDEO_PRESET")
	v.BindEnv("transcoding.video.crf", "TRANSCODING_VIDEO_CRF")
	v.BindEnv("transcoding.video.format", "TRANSCODING_VIDEO_FORMAT")
	v.BindEnv("transcoding.video.mime_type", "TRANSCODING_VIDEO_MIME_TYPE")

	v.BindEnv("transcoding.audio.codec", "TRANSCODING_AUDIO_CODEC")
	v.BindEnv("transcoding.audio.bitrate", "TRANSCODING_AUDIO_BITRATE")
	v.BindEnv("transcoding.audio.format", "TRANSCODING_AUDIO_FORMAT")
	v.BindEnv("transcoding.audio.sample_rate", "TRANSCODING_AUDIO_SAMPLE_RATE")
	v.BindEnv("transcoding.audio.channels", "TRANSCODING_AUDIO_CHANNELS")
	v.BindEnv("transcoding.audio.mime_type", "TRANSCODING_AUDIO_MIME_TYPE")

	v.BindEnv("transcoding.image.max_width", "TRANSCODING_IMAGE_MAX_WIDTH")
	v.BindEnv("transcoding.image.max_height", "TRANSCODING_IMAGE_MAX_HEIGHT")
	v.BindEnv("transcoding.image.quality", "TRANSCODING_IMAGE_QUALITY")
	v.BindEnv("transcoding.image.format", "TRANSCODING_IMAGE_FORMAT")
	v.BindEnv("transcoding.image.strip_metadata", "TRANSCODING_IMAGE_STRIP_METADATA")

	// Object Storage configuration bindings
	v.BindEnv("aws.s3.enabled", "AWS_S3_ENABLED")
	v.BindEnv("aws.s3.access_key_id", "AWS_S3_ACCESS_KEY_ID")
	v.BindEnv("aws.s3.secret_access_key", "AWS_S3_SECRET_ACCESS_KEY")
	v.BindEnv("aws.s3.region", "AWS_S3_REGION")
	v.BindEnv("aws.s3.bucket", "AWS_S3_BUCKET")
	v.BindEnv("aws.s3.presigned_url_expiry", "AWS_S3_PRESIGNED_URL_EXPIRY")
	v.BindEnv("aws.s3.custom_domain", "AWS_S3_CUSTOM_DOMAIN")
	v.BindEnv("aws.s3.endpoint_url", "AWS_S3_ENDPOINT_URL")
	v.BindEnv("aws.s3.prefix", "AWS_S3_PREFIX")

	// Sentry configuration bindings
	v.BindEnv("sentry.dsn", "SENTRY_DSN")
	v.BindEnv("sentry.environment", "SENTRY_ENVIRONMENT")
	v.BindEnv("sentry.traces_sample_rate", "SENTRY_TRACES_SAMPLE_RATE")
	v.BindEnv("sentry.profiles_sample_rate", "SENTRY_PROFILES_SAMPLE_RATE")

	// Redis configuration bindings
	v.BindEnv("redis.host", "REDIS_HOST")
	v.BindEnv("redis.port", "REDIS_PORT")
	v.BindEnv("redis.password", "REDIS_PASSWORD")
	v.BindEnv("redis.db", "REDIS_DB")
	v.BindEnv("redis.pool_size", "REDIS_POOL_SIZE")
	v.BindEnv("redis.min_idle", "REDIS_MIN_IDLE")
	v.BindEnv("redis.max_retries", "REDIS_MAX_RETRIES")
	v.BindEnv("redis.dial_timeout", "REDIS_DIAL_TIMEOUT")
	v.BindEnv("redis.read_timeout", "REDIS_READ_TIMEOUT")
	v.BindEnv("redis.write_timeout", "REDIS_WRITE_TIMEOUT")
	v.BindEnv("redis.tls", "REDIS_TLS")

	// Webhook configuration bindings
	v.BindEnv("webhook.url", "WEBHOOK_URL")
	v.BindEnv("webhook.secret", "WEBHOOK_SECRET")

	// Directories configuration bindings
	v.BindEnv("directories.uploads", "UPLOADS_DIR")
	v.BindEnv("directories.processed", "PROCESSED_DIR")
	v.BindEnv("directories.thumbnails", "THUMBNAILS_DIR")
	v.BindEnv("directories.originals", "ORIGINALS_DIR")

	// Logging configuration bindings
	v.BindEnv("logging.level", "LOG_LEVEL")

	instanceID, err := generateInstanceID()
	if err != nil {
		return nil, err
	}
	v.Set("server.instance_id", instanceID)

	cfg := &Config{}
	if err := v.Unmarshal(cfg); err != nil {
		return nil, err
	}

	// Normalize the logging level
	cfg.Logging.Level = normalizeLogLevel(cfg.Logging.Level)

	return cfg, nil
}
