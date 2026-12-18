package tracing

import (
	"context"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestInitWithExporterEmitsValidSpanAndTraceID(t *testing.T) {
	memExp := tracetest.NewInMemoryExporter()
	prov, err := initWithExporter(Config{
		ServiceName: "test-order-service",
		Environment: "test",
		SampleRatio: 1.0,
		Enabled:     true,
	}, memExp)
	if err != nil {
		t.Fatalf("initWithExporter: %v", err)
	}
	defer func() {
		_ = prov.Shutdown(context.Background())
	}()

	ctx, span := Tracer("test").Start(context.Background(), "create_order")
	sc := span.SpanContext()
	if !sc.IsValid() || !sc.IsSampled() {
		t.Fatalf("expected valid sampled span context, got %+v", sc)
	}
	span.End()

	if err := prov.ForceFlush(ctx); err != nil {
		t.Fatalf("force flush: %v", err)
	}

	spans := memExp.GetSpans()
	if len(spans) != 1 {
		t.Fatalf("expected 1 exported span, got %d", len(spans))
	}
	if spans[0].Name != "create_order" {
		t.Fatalf("expected span name create_order, got %q", spans[0].Name)
	}
	if otel.GetTextMapPropagator() == nil {
		t.Fatalf("expected global text map propagator configured")
	}
}

func TestNormalizeEndpoint(t *testing.T) {
	if got := normalizeEndpoint("http://tempo:4318/"); got != "tempo:4318" {
		t.Fatalf("unexpected normalized endpoint: %q", got)
	}
	if got := normalizeEndpoint("tempo:4318"); got != "tempo:4318" {
		t.Fatalf("unexpected normalized endpoint: %q", got)
	}
}
