package middleware

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/clm-platform/clm/internal/logger"
	"github.com/clm-platform/clm/internal/telemetry"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestMiddlewareTracePropagationAndPanicRecovery(t *testing.T) {
	reg := telemetry.NewRegistry()
	metrics := telemetry.NewAppMetrics(reg, "test-service")
	var logBuf bytes.Buffer
	log := logger.New(logger.Options{
		ServiceName: "test-service",
		Level:       "INFO",
		Output:      &logBuf,
	})

	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/orders/{id}", func(w http.ResponseWriter, r *http.Request) {
		tc := logger.TraceContextFrom(r.Context())
		WriteJSON(w, http.StatusOK, map[string]string{
			"trace_id":       tc.TraceID,
			"correlation_id": tc.CorrelationID,
			"route":          NormalizeRoute(r),
		})
	})
	mux.HandleFunc("GET /api/v1/panic", func(http.ResponseWriter, *http.Request) {
		panic("boom")
	})

	handler := Instrument(mux, log, metrics, 1024)

	inTraceID := "4bf92f3577b34da6a3ce929d0e0e4736"
	req := httptest.NewRequest(http.MethodGet, "/api/v1/orders/ord-12345", nil)
	req.Header.Set(HeaderCorrelationID, "corr-abc")
	req.Header.Set(HeaderTraceparent, logger.FormatTraceparent(inTraceID, "00f067aa0ba902b7"))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	if rec.Header().Get(HeaderCorrelationID) != "corr-abc" {
		t.Fatalf("expected correlation id echoed, got %q", rec.Header().Get(HeaderCorrelationID))
	}
	if !strings.Contains(rec.Body.String(), inTraceID) || !strings.Contains(rec.Body.String(), "/api/v1/orders/{id}") {
		t.Fatalf("unexpected response body: %s", rec.Body.String())
	}

	// Panic recovery
	panicReq := httptest.NewRequest(http.MethodGet, "/api/v1/panic", nil)
	panicRec := httptest.NewRecorder()
	handler.ServeHTTP(panicRec, panicReq)
	if panicRec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500 on panic, got %d", panicRec.Code)
	}
	if !strings.Contains(logBuf.String(), "unhandled panic") {
		t.Fatalf("expected panic error log, got: %s", logBuf.String())
	}
}

func TestReadyHandler(t *testing.T) {
	okHandler := ReadyHandler("svc", map[string]ReadyCheck{
		"db": func(_ context.Context) error { return nil },
	})
	rec := httptest.NewRecorder()
	okHandler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ready", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}

	failHandler := ReadyHandler("svc", map[string]ReadyCheck{
		"db": func(_ context.Context) error { return errors.New("connection refused") },
	})
	rec2 := httptest.NewRecorder()
	failHandler.ServeHTTP(rec2, httptest.NewRequest(http.MethodGet, "/ready", nil))
	if rec2.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503, got %d", rec2.Code)
	}
}

func TestMiddlewareUnifiesOTelTraceIDInLogsAndExemplars(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	prevTP := otel.GetTracerProvider()
	prevProp := otel.GetTextMapPropagator()
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		_ = tp.Shutdown(context.Background())
		otel.SetTracerProvider(prevTP)
		otel.SetTextMapPropagator(prevProp)
	})

	reg := telemetry.NewRegistry()
	metrics := telemetry.NewAppMetrics(reg, "order-service")
	var logBuf bytes.Buffer
	log := logger.New(logger.Options{ServiceName: "order-service", Level: "DEBUG", DebugSampleRate: 1.0, Output: &logBuf})

	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/orders", func(w http.ResponseWriter, r *http.Request) {
		log.Info(r.Context(), "order test", nil)
		WriteJSON(w, http.StatusCreated, map[string]string{"ok": "true"})
	})

	rec := httptest.NewRecorder()
	Instrument(mux, log, metrics, 1024).ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/orders", nil))

	spans := exp.GetSpans()
	if len(spans) != 1 {
		t.Fatalf("expected 1 OTel span, got %d", len(spans))
	}
	otelTraceID := spans[0].SpanContext.TraceID().String()
	otelSpanID := spans[0].SpanContext.SpanID().String()

	if !strings.Contains(logBuf.String(), otelTraceID) || !strings.Contains(logBuf.String(), otelSpanID) {
		t.Fatalf("expected log line to contain OTel trace_id=%s and span_id=%s, got:\n%s",
			otelTraceID, otelSpanID, logBuf.String())
	}

	// Verify OpenMetrics output includes the trace_id exemplar.
	mRec := httptest.NewRecorder()
	mReq := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	mReq.Header.Set("Accept", "application/openmetrics-text; version=1.0.0")
	telemetry.MetricsHandler(reg).ServeHTTP(mRec, mReq)
	if !strings.Contains(mRec.Body.String(), `trace_id="`+otelTraceID+`"`) {
		t.Fatalf("expected OpenMetrics exemplar with trace_id=%s, got:\n%s", otelTraceID, mRec.Body.String())
	}
}
