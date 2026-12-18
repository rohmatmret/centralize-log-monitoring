package models

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
)

// LogLevel enumerates normalized log severity levels.
type LogLevel string

const (
	LevelDebug LogLevel = "DEBUG"
	LevelInfo  LogLevel = "INFO"
	LevelWarn  LogLevel = "WARN"
	LevelError LogLevel = "ERROR"
)

// LogCategory classifies log streams for routing and auditing.
type LogCategory string

const (
	CategoryApplication LogCategory = "application"
	CategoryError       LogCategory = "error"
	CategoryAudit       LogCategory = "audit"
)

// Routing keys on clm.logs.exchange.
const (
	RoutingKeyApplication = "logs.application"
	RoutingKeyError       = "logs.error"
	RoutingKeyAudit       = "logs.audit"
)

// clmEventNamespace is a fixed UUIDv5 namespace for deterministic event ID fallback
// when an incoming log record lacks a source-generated event_id.
var clmEventNamespace = uuid.MustParse("6b9f7a2c-41e4-4c68-9f0a-7c1d3e9b5201")

// LogEvent is the canonical structured log schema shared across services,
// Fluent Bit enrichment, the ingestion gateway, RabbitMQ, and PostgreSQL.
type LogEvent struct {
	EventID       string         `json:"event_id"`
	Timestamp     time.Time      `json:"timestamp"`
	ServiceName   string         `json:"service_name"`
	Environment   string         `json:"environment"`
	Level         LogLevel       `json:"level"`
	Category      LogCategory    `json:"category"`
	Message       string         `json:"message"`
	TraceID       string         `json:"trace_id,omitempty"`
	SpanID        string         `json:"span_id,omitempty"`
	CorrelationID string         `json:"correlation_id,omitempty"`
	OrderID       string         `json:"order_id,omitempty"`
	ContainerID   string         `json:"container_id,omitempty"`
	Metadata      map[string]any `json:"metadata,omitempty"`
}

// ParseLogLevel normalizes arbitrary log level strings into a canonical LogLevel.
func ParseLogLevel(raw string) (LogLevel, bool) {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "DEBUG", "TRACE":
		return LevelDebug, true
	case "INFO", "INFORMATION":
		return LevelInfo, true
	case "WARN", "WARNING":
		return LevelWarn, true
	case "ERROR", "ERR", "FATAL", "CRITICAL", "PANIC":
		return LevelError, true
	default:
		return "", false
	}
}

// NormalizeCategory ensures category aligns with known values and level semantics.
func NormalizeCategory(raw string, level LogLevel) LogCategory {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case string(CategoryAudit):
		return CategoryAudit
	case string(CategoryError):
		return CategoryError
	case string(CategoryApplication):
		if level == LevelError {
			return CategoryError
		}
		return CategoryApplication
	default:
		if level == LevelError {
			return CategoryError
		}
		return CategoryApplication
	}
}

// Normalize validates and normalizes a LogEvent in place.
// If EventID is empty, a deterministic UUIDv5 is derived from the record's stable fields
// so retried deliveries remain idempotent in PostgreSQL.
func (e *LogEvent) Normalize(defaultEnv string) error {
	e.ServiceName = strings.TrimSpace(e.ServiceName)
	if e.ServiceName == "" {
		return errors.New("service_name is required")
	}

	e.Message = strings.TrimSpace(e.Message)
	if e.Message == "" {
		return errors.New("message is required")
	}

	if e.Timestamp.IsZero() {
		e.Timestamp = time.Now().UTC()
	} else {
		e.Timestamp = e.Timestamp.UTC()
	}

	lvl, ok := ParseLogLevel(string(e.Level))
	if !ok {
		if strings.TrimSpace(string(e.Level)) == "" {
			lvl = LevelInfo
		} else {
			return fmt.Errorf("unsupported log level: %q", e.Level)
		}
	}
	e.Level = lvl
	e.Category = NormalizeCategory(string(e.Category), e.Level)

	e.Environment = strings.TrimSpace(e.Environment)
	if e.Environment == "" {
		if defaultEnv != "" {
			e.Environment = defaultEnv
		} else {
			e.Environment = "local"
		}
	}

	if e.Metadata == nil {
		e.Metadata = map[string]any{}
	}

	e.EventID = strings.TrimSpace(e.EventID)
	if e.EventID == "" {
		e.EventID = GenerateDeterministicEventID(*e)
	} else if _, err := uuid.Parse(e.EventID); err != nil {
		return fmt.Errorf("invalid event_id %q: must be a valid UUID", e.EventID)
	}

	return nil
}

// RoutingKey determines the RabbitMQ routing key on clm.logs.exchange.
// ERROR logs always route to logs.error; AUDIT logs route to logs.audit;
// all other application logs route to logs.application.
func (e LogEvent) RoutingKey() string {
	if e.Level == LevelError || e.Category == CategoryError {
		return RoutingKeyError
	}
	if e.Category == CategoryAudit {
		return RoutingKeyAudit
	}
	return RoutingKeyApplication
}

// GenerateDeterministicEventID builds a deterministic UUIDv5 from stable log attributes
// when an upstream producer omitted event_id.
func GenerateDeterministicEventID(e LogEvent) string {
	metaBytes, _ := json.Marshal(e.Metadata)
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "%s|%s|%s|%s|%s|%s|%s|%s|%s|%s",
		e.Timestamp.UTC().Format(time.RFC3339Nano),
		e.ServiceName,
		e.Environment,
		e.Level,
		e.Category,
		e.Message,
		e.TraceID,
		e.CorrelationID,
		e.OrderID,
		e.ContainerID,
	)
	h.Write(metaBytes)
	return uuid.NewSHA1(clmEventNamespace, h.Sum(nil)).String()
}

// NewEventID generates a time-ordered UUIDv7 (falling back to UUIDv4 if unavailable).
func NewEventID() string {
	if id, err := uuid.NewV7(); err == nil {
		return id.String()
	}
	return uuid.NewString()
}
