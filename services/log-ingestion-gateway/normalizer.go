package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/clm-platform/clm/internal/models"
)

// ParsePayload decodes either a JSON array of records (Fluent Bit format=json)
// or a single JSON object record.
func ParsePayload(raw []byte) ([]map[string]any, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, errors.New("empty request body")
	}

	switch trimmed[0] {
	case '[':
		var arr []map[string]any
		if err := json.Unmarshal(trimmed, &arr); err != nil {
			return nil, fmt.Errorf("invalid JSON array: %w", err)
		}
		if len(arr) == 0 {
			return nil, errors.New("empty log batch")
		}
		return arr, nil
	case '{':
		var single map[string]any
		if err := json.Unmarshal(trimmed, &single); err != nil {
			return nil, fmt.Errorf("invalid JSON object: %w", err)
		}
		return []map[string]any{single}, nil
	default:
		return nil, errors.New("payload must be a JSON object or JSON array")
	}
}

// NormalizeRecord converts a raw Fluent Bit or direct HTTP map into a canonical LogEvent.
func NormalizeRecord(rec map[string]any, defaultEnv string) (models.LogEvent, error) {
	if len(rec) == 0 {
		return models.LogEvent{}, errors.New("empty log record")
	}

	ev := models.LogEvent{
		EventID:       firstString(rec, "event_id"),
		ServiceName:   firstString(rec, "service_name", "container_service", "service"),
		Environment:   firstString(rec, "environment", "container_env", "env"),
		Level:         models.LogLevel(firstString(rec, "level", "severity")),
		Category:      models.LogCategory(firstString(rec, "category", "log_category")),
		Message:       firstString(rec, "message", "msg", "log"),
		TraceID:       firstString(rec, "trace_id"),
		SpanID:        firstString(rec, "span_id"),
		CorrelationID: firstString(rec, "correlation_id"),
		OrderID:       firstString(rec, "order_id"),
		ContainerID:   firstString(rec, "container_id"),
		Metadata:      map[string]any{},
	}

	// Also inspect Docker attrs map if Fluent Bit didn't already hoist them.
	if attrs, ok := rec["attrs"].(map[string]any); ok {
		if ev.ServiceName == "" {
			ev.ServiceName = firstString(attrs, "com.clm.service", "service_name")
		}
		if ev.Environment == "" {
			ev.Environment = firstString(attrs, "com.clm.env", "environment")
		}
	}

	// Preserve original event timestamp first, falling back to Docker time or Fluent Bit ingestion timestamp.
	if ts, ok := extractTimestamp(rec, "timestamp", "time", "fluentbit_ingested_at", "date"); ok {
		ev.Timestamp = ts
	}

	// Copy structured metadata if present.
	if metaMap, ok := rec["metadata"].(map[string]any); ok {
		for k, v := range metaMap {
			ev.Metadata[k] = v
		}
	}

	// Preserve helpful container/runtime fields into metadata without polluting top-level schema.
	reserved := map[string]struct{}{
		"event_id": {}, "timestamp": {}, "time": {}, "date": {}, "fluentbit_ingested_at": {},
		"service_name": {}, "container_service": {}, "service": {},
		"environment": {}, "container_env": {}, "env": {},
		"level": {}, "severity": {}, "category": {}, "log_category": {},
		"message": {}, "msg": {}, "log": {},
		"trace_id": {}, "span_id": {}, "correlation_id": {}, "order_id": {},
		"container_id": {}, "metadata": {}, "attrs": {}, "clm_collect": {},
	}
	for k, v := range rec {
		if _, skip := reserved[k]; skip {
			continue
		}
		if _, exists := ev.Metadata[k]; !exists {
			ev.Metadata[k] = v
		}
	}

	if err := ev.Normalize(defaultEnv); err != nil {
		return models.LogEvent{}, err
	}
	return ev, nil
}

func firstString(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if v, ok := m[k]; ok && v != nil {
			if s, ok := v.(string); ok {
				if trimmed := strings.TrimSpace(s); trimmed != "" {
					return trimmed
				}
			}
		}
	}
	return ""
}

func extractTimestamp(m map[string]any, keys ...string) (time.Time, bool) {
	for _, k := range keys {
		raw, ok := m[k]
		if !ok || raw == nil {
			continue
		}
		switch v := raw.(type) {
		case string:
			v = strings.TrimSpace(v)
			if v == "" {
				continue
			}
			for _, layout := range []string{
				time.RFC3339Nano,
				time.RFC3339,
				"2006-01-02T15:04:05.999999999Z0700",
				"2006-01-02 15:04:05.999999999Z07:00",
			} {
				if t, err := time.Parse(layout, v); err == nil {
					return t.UTC(), true
				}
			}
		case float64:
			if v > 0 {
				sec, frac := math.Modf(v)
				return time.Unix(int64(sec), int64(frac*1e9)).UTC(), true
			}
		case int64:
			if v > 0 {
				return time.Unix(v, 0).UTC(), true
			}
		}
	}
	return time.Time{}, false
}
