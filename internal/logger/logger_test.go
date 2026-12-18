package logger

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/clm-platform/clm/internal/models"
)

func TestLoggerStructuredOutputAndContext(t *testing.T) {
	var buf bytes.Buffer
	log := New(Options{
		ServiceName:     "order-service",
		Environment:     "test",
		Level:           "DEBUG",
		DebugSampleRate: 1.0,
		Output:          &buf,
	})

	ctx := WithTraceContext(context.Background(), TraceContext{
		TraceID:       "4bf92f3577b34da6a3ce929d0e0e4736",
		SpanID:        "00f067aa0ba902b7",
		CorrelationID: "corr-123",
	})
	ctx = WithOrderID(ctx, "ord-999")

	log.Audit(ctx, "order confirmed", map[string]any{"amount_cents": 5000})

	var ev models.LogEvent
	if err := json.Unmarshal(bytes.TrimSpace(buf.Bytes()), &ev); err != nil {
		t.Fatalf("invalid json log line: %v", err)
	}
	if ev.EventID == "" || ev.ServiceName != "order-service" || ev.Environment != "test" {
		t.Fatalf("unexpected envelope: %+v", ev)
	}
	if ev.Category != models.CategoryAudit || ev.Level != models.LevelInfo {
		t.Fatalf("expected audit category/INFO level, got %s/%s", ev.Category, ev.Level)
	}
	if ev.TraceID != "4bf92f3577b34da6a3ce929d0e0e4736" || ev.CorrelationID != "corr-123" || ev.OrderID != "ord-999" {
		t.Fatalf("context propagation failed: %+v", ev)
	}
}

func TestLoggerDebugSamplingNeverDropsErrorOrAudit(t *testing.T) {
	var buf bytes.Buffer
	log := New(Options{
		ServiceName:     "payment-service",
		Environment:     "test",
		Level:           "DEBUG",
		DebugSampleRate: 0.1, // 10%
		Output:          &buf,
	})

	ctx := context.Background()
	for range 1000 {
		log.Debug(ctx, "debug detail", nil)
	}
	debugLines := countNonEmptyLines(buf.String())
	if debugLines != 100 {
		t.Fatalf("expected 100 sampled debug logs (10%% of 1000), got %d", debugLines)
	}

	// Even when LOG_LEVEL=ERROR and DebugSampleRate=0, ERROR and AUDIT must ALWAYS emit.
	buf.Reset()
	strict := New(Options{
		ServiceName:     "payment-service",
		Environment:     "test",
		Level:           "ERROR",
		DebugSampleRate: 0.0,
		Output:          &buf,
	})
	strict.Debug(ctx, "dropped debug", nil)
	strict.Info(ctx, "dropped info", nil)
	strict.Error(ctx, "critical error", nil)
	strict.Audit(ctx, "audit record", nil)

	lines := countNonEmptyLines(buf.String())
	if lines != 2 {
		t.Fatalf("expected exactly 2 logs (ERROR + AUDIT), got %d:\n%s", lines, buf.String())
	}
}

func TestTraceparentParsing(t *testing.T) {
	tid := NewTraceID()
	sid := NewSpanID()
	tp := FormatTraceparent(tid, sid)

	gotTID, gotSID, ok := ParseTraceparent(tp)
	if !ok || gotTID != tid || gotSID != sid {
		t.Fatalf("failed round-trip traceparent %q -> (%q, %q, %v)", tp, gotTID, gotSID, ok)
	}

	if _, _, ok := ParseTraceparent("invalid"); ok {
		t.Fatalf("expected invalid traceparent to fail")
	}
	if _, _, ok := ParseTraceparent("00-00000000000000000000000000000000-00f067aa0ba902b7-01"); ok {
		t.Fatalf("expected all-zero trace_id to be rejected")
	}
}

func countNonEmptyLines(s string) int {
	n := 0
	for _, line := range strings.Split(s, "\n") {
		if strings.TrimSpace(line) != "" {
			n++
		}
	}
	return n
}
