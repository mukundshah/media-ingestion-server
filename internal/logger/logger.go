package logger

import (
	"context"
	"fmt"
	"log"
	"os"
	"runtime"
	"strings"
	"time"

	"github.com/getsentry/sentry-go"
)

// ANSI color codes
const (
	colorReset  = "\033[0m"
	colorRed    = "\033[31m"
	colorGreen  = "\033[32m"
	colorYellow = "\033[33m"
	colorBlue   = "\033[34m"
)

// LogLevel represents the severity of a log message
type LogLevel string

const (
	// LogLevelDebug represents debug level logs
	LogLevelDebug LogLevel = "DEBUG"
	// LogLevelInfo represents info level logs
	LogLevelInfo LogLevel = "INFO"
	// LogLevelWarn represents warning level logs
	LogLevelWarn LogLevel = "WARN"
	// LogLevelError represents error level logs
	LogLevelError LogLevel = "ERROR"
)

// Logger is the interface for logging
type Logger interface {
	Debug(ctx context.Context, msg string, args ...interface{})
	Info(ctx context.Context, msg string, args ...interface{})
	Warn(ctx context.Context, msg string, args ...interface{})
	Error(ctx context.Context, err error, msg string, args ...interface{})
}

// logger implements the Logger interface
type logger struct {
	level LogLevel
}

// Package-level logger instance and context
var (
	defaultLogger Logger
	defaultCtx    context.Context
)

// Init initializes the default logger with the given level
func Init(level LogLevel) {
	defaultLogger = New(level)
	defaultCtx = context.Background()
}

// New creates a new logger instance
func New(level LogLevel) Logger {
	return &logger{
		level: level,
	}
}

// getCallerInfo returns the file and line number of the caller
func getCallerInfo() string {
	// Skip 4 frames to get to the actual caller:
	// 1. runtime.Caller
	// 2. getCallerInfo
	// 3. log
	// 4. logger method (Debug/Info/Warn/Error)
	_, file, line, ok := runtime.Caller(4)
	if !ok {
		return "unknown"
	}
	parts := strings.Split(file, "/")
	if len(parts) > 2 {
		file = strings.Join(parts[len(parts)-2:], "/")
	}
	return fmt.Sprintf("%s:%d", file, line)
}

// formatMessage formats the log message with arguments
func formatMessage(msg string, args ...interface{}) string {
	if len(args) == 0 {
		return msg
	}
	return fmt.Sprintf(msg, args...)
}

// getColorForLevel returns the appropriate color code for the log level
func getColorForLevel(level LogLevel) string {
	switch level {
	case LogLevelDebug:
		return colorBlue
	case LogLevelInfo:
		return colorGreen
	case LogLevelWarn:
		return colorYellow
	case LogLevelError:
		return colorRed
	default:
		return colorReset
	}
}

// log writes a log message with the given level
func (l *logger) log(ctx context.Context, level LogLevel, msg string, args ...interface{}) {
	formattedMsg := formatMessage(msg, args...)
	caller := getCallerInfo()
	color := getColorForLevel(level)
	timestamp := time.Now().Format("2006-01-02 15:04:05.000")

	// Create log entry with color and timestamp
	logEntry := fmt.Sprintf("%s[%s]%s %s %s %s", color, level, colorReset, timestamp, caller, formattedMsg)

	// Write to stdout/stderr based on level
	switch level {
	case LogLevelError:
		log.New(os.Stderr, "", 0).Println(logEntry)
	default:
		log.New(os.Stdout, "", 0).Println(logEntry)
	}
}

// Debug logs a debug message
func (l *logger) Debug(ctx context.Context, msg string, args ...interface{}) {
	if l.level == LogLevelDebug {
		l.log(ctx, LogLevelDebug, msg, args...)
	}
}

// Info logs an info message
func (l *logger) Info(ctx context.Context, msg string, args ...interface{}) {
	if l.level == LogLevelDebug || l.level == LogLevelInfo {
		l.log(ctx, LogLevelInfo, msg, args...)
	}
}

// Warn logs a warning message
func (l *logger) Warn(ctx context.Context, msg string, args ...interface{}) {
	if l.level != LogLevelError {
		l.log(ctx, LogLevelWarn, msg, args...)
	}
}

// Error logs an error message and sends it to Sentry
func (l *logger) Error(ctx context.Context, err error, msg string, args ...interface{}) {
	formattedMsg := formatMessage(msg, args...)
	caller := getCallerInfo()
	color := getColorForLevel(LogLevelError)
	timestamp := time.Now().Format("2006-01-02 15:04:05.000")

	// Log the error with color and timestamp
	logEntry := fmt.Sprintf("%s[%s]%s %s %s %s: %v", color, LogLevelError, colorReset, timestamp, caller, formattedMsg, err)
	log.New(os.Stderr, "", 0).Println(logEntry)

	// Send to Sentry if available
	if hub := sentry.CurrentHub(); hub != nil {
		hub.WithScope(func(scope *sentry.Scope) {
			scope.SetTag("location", caller)
			scope.SetExtra("message", formattedMsg)
			hub.CaptureException(err)
		})
	}
}

// Package-level convenience functions

// Debug logs a debug message using the default logger and context
func Debug(msg string, args ...interface{}) {
	if defaultLogger != nil {
		defaultLogger.Debug(defaultCtx, msg, args...)
	}
}

// Info logs an info message using the default logger and context
func Info(msg string, args ...interface{}) {
	if defaultLogger != nil {
		defaultLogger.Info(defaultCtx, msg, args...)
	}
}

// Warn logs a warning message using the default logger and context
func Warn(msg string, args ...interface{}) {
	if defaultLogger != nil {
		defaultLogger.Warn(defaultCtx, msg, args...)
	}
}

// Error logs an error message using the default logger and context
func Error(err error, msg string, args ...interface{}) {
	if defaultLogger != nil {
		defaultLogger.Error(defaultCtx, err, msg, args...)
	}
}

// DebugWithContext logs a debug message using the default logger with a custom context
func DebugWithContext(ctx context.Context, msg string, args ...interface{}) {
	if defaultLogger != nil {
		defaultLogger.Debug(ctx, msg, args...)
	}
}

// InfoWithContext logs an info message using the default logger with a custom context
func InfoWithContext(ctx context.Context, msg string, args ...interface{}) {
	if defaultLogger != nil {
		defaultLogger.Info(ctx, msg, args...)
	}
}

// WarnWithContext logs a warning message using the default logger with a custom context
func WarnWithContext(ctx context.Context, msg string, args ...interface{}) {
	if defaultLogger != nil {
		defaultLogger.Warn(ctx, msg, args...)
	}
}

// ErrorWithContext logs an error message using the default logger with a custom context
func ErrorWithContext(ctx context.Context, err error, msg string, args ...interface{}) {
	if defaultLogger != nil {
		defaultLogger.Error(ctx, err, msg, args...)
	}
}
