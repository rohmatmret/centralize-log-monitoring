package logger

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strings"
)

type ctxKey int

const (
	ctxKeyTrace ctxKey = iota
	ctxKeyOrderID
)

// TraceContext holds distributed tracing and request correlation metadata.
type TraceContext struct {
	TraceID       string
	SpanID        string
	CorrelationID string
}

// WithTraceContext attaches TraceContext to a context.
func WithTraceContext(ctx context.Context, tc TraceContext) context.Context {
	return context.WithValue(ctx, ctxKeyTrace, tc)
}

// TraceContextFrom retrieves TraceContext from a context.
func TraceContextFrom(ctx context.Context) TraceContext {
	if ctx == nil {
		return TraceContext{}
	}
	if tc, ok := ctx.Value(ctxKeyTrace).(TraceContext); ok {
		return tc
	}
	return TraceContext{}
}

// WithOrderID attaches an order_id to a context for automatic log enrichment.
func WithOrderID(ctx context.Context, orderID string) context.Context {
	return context.WithValue(ctx, ctxKeyOrderID, strings.TrimSpace(orderID))
}

// OrderIDFrom retrieves order_id from a context.
func OrderIDFrom(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	if id, ok := ctx.Value(ctxKeyOrderID).(string); ok {
		return id
	}
	return ""
}

// NewTraceID generates a W3C-compliant 16-byte (32-hex-char) trace ID.
func NewTraceID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// NewSpanID generates a W3C-compliant 8-byte (16-hex-char) span ID.
func NewSpanID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// FormatTraceparent formats a W3C traceparent header: 00-<trace_id>-<span_id>-01.
func FormatTraceparent(traceID, spanID string) string {
	return fmt.Sprintf("00-%s-%s-01", traceID, spanID)
}

// ParseTraceparent parses a W3C traceparent header and extracts trace_id and parent_span_id.
func ParseTraceparent(header string) (traceID, parentSpanID string, ok bool) {
	parts := strings.Split(strings.TrimSpace(header), "-")
	if len(parts) != 4 {
		return "", "", false
	}
	if len(parts[0]) != 2 || len(parts[1]) != 32 || len(parts[2]) != 16 || len(parts[3]) != 2 {
		return "", "", false
	}
	if !isValidHex(parts[1]) || !isValidHex(parts[2]) {
		return "", "", false
	}
	if parts[1] == "00000000000000000000000000000000" || parts[2] == "0000000000000000" {
		return "", "", false
	}
	return strings.ToLower(parts[1]), strings.ToLower(parts[2]), true
}

func isValidHex(s string) bool {
	_, err := hex.DecodeString(s)
	return err == nil
}
