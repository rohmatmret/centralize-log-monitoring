package tracing

import (
	"context"
	"fmt"
	"strings"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// Config configures the OpenTelemetry TracerProvider exporting OTLP HTTP spans to Grafana Tempo.
type Config struct {
	ServiceName    string
	Environment    string
	OTLPEndpoint   string  // e.g. "tempo:4318" or "http://tempo:4318"
	SampleRatio    float64 // 0.0 to 1.0 (ParentBased TraceIDRatioBased)
	Enabled        bool
	MaxQueueSize   int
	MaxExportBatch int
	BatchTimeout   time.Duration
}

// Provider wraps the OpenTelemetry TracerProvider lifecycle for clean shutdown.
type Provider struct {
	tp *sdktrace.TracerProvider
}

// Init registers a global OpenTelemetry TracerProvider and W3C TraceContext propagator.
// Spans are exported asynchronously via a bounded non-blocking BatchSpanProcessor so a
// Tempo outage can never block or degrade business request processing.
func Init(ctx context.Context, cfg Config) (*Provider, error) {
	// Always configure W3C TraceContext + Baggage propagation so trace headers propagate
	// consistently even when tracing export is disabled.
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	if !cfg.Enabled || strings.TrimSpace(cfg.OTLPEndpoint) == "" {
		return &Provider{}, nil
	}

	endpoint := normalizeEndpoint(cfg.OTLPEndpoint)
	exporter, err := otlptracehttp.New(ctx,
		otlptracehttp.WithEndpoint(endpoint),
		otlptracehttp.WithInsecure(),
		otlptracehttp.WithTimeout(3*time.Second),
	)
	if err != nil {
		return nil, fmt.Errorf("create otlp http trace exporter: %w", err)
	}

	return initWithExporter(cfg, exporter)
}

func initWithExporter(cfg Config, exporter sdktrace.SpanExporter) (*Provider, error) {
	env := strings.TrimSpace(cfg.Environment)
	if env == "" {
		env = "local"
	}

	ratio := cfg.SampleRatio
	if ratio < 0 {
		ratio = 0
	}
	if ratio > 1 {
		ratio = 1
	}

	maxQueue := cfg.MaxQueueSize
	if maxQueue <= 0 {
		maxQueue = 2048
	}
	maxBatch := cfg.MaxExportBatch
	if maxBatch <= 0 {
		maxBatch = 512
	}
	batchTimeout := cfg.BatchTimeout
	if batchTimeout <= 0 {
		batchTimeout = 2 * time.Second
	}

	res := resource.NewSchemaless(
		attribute.String("service.name", cfg.ServiceName),
		attribute.String("deployment.environment", env),
		attribute.String("deployment.environment.name", env),
	)

	// Non-blocking BatchSpanProcessor drops spans cleanly when queue is full (bounded memory,
	// zero request-path blocking if Tempo is unreachable).
	bsp := sdktrace.NewBatchSpanProcessor(
		exporter,
		sdktrace.WithMaxQueueSize(maxQueue),
		sdktrace.WithMaxExportBatchSize(maxBatch),
		sdktrace.WithBatchTimeout(batchTimeout),
	)

	tp := sdktrace.NewTracerProvider(
		sdktrace.WithResource(res),
		sdktrace.WithSpanProcessor(bsp),
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(ratio))),
	)
	otel.SetTracerProvider(tp)

	return &Provider{tp: tp}, nil
}

// ForceFlush flushes any buffered spans immediately.
func (p *Provider) ForceFlush(ctx context.Context) error {
	if p == nil || p.tp == nil {
		return nil
	}
	return p.tp.ForceFlush(ctx)
}

// Shutdown flushes buffered spans within the given timeout context.
func (p *Provider) Shutdown(ctx context.Context) error {
	if p == nil || p.tp == nil {
		return nil
	}
	return p.tp.Shutdown(ctx)
}

// Tracer returns an OpenTelemetry Tracer scoped to componentName.
func Tracer(componentName string) trace.Tracer {
	return otel.Tracer(componentName)
}

func normalizeEndpoint(raw string) string {
	s := strings.TrimSpace(raw)
	s = strings.TrimPrefix(s, "http://")
	s = strings.TrimPrefix(s, "https://")
	return strings.TrimRight(s, "/")
}
