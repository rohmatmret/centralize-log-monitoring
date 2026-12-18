package middleware

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/clm-platform/clm/internal/logger"
	"github.com/clm-platform/clm/internal/models"
	"github.com/clm-platform/clm/internal/telemetry"
)

const (
	HeaderCorrelationID = "X-Correlation-ID"
	HeaderTraceparent   = "traceparent"
	HeaderTraceID       = "X-Trace-ID"
)

type statusRecorder struct {
	http.ResponseWriter
	statusCode int
	bytes      int
}

func (sr *statusRecorder) WriteHeader(code int) {
	sr.statusCode = code
	sr.ResponseWriter.WriteHeader(code)
}

func (sr *statusRecorder) Write(b []byte) (int, error) {
	n, err := sr.ResponseWriter.Write(b)
	sr.bytes += n
	return n, err
}

// InjectTraceHeaders propagates correlation ID and W3C traceparent onto outbound HTTP requests.
// When an active OpenTelemetry span exists in ctx, OTel injects the exact span context so
// downstream traces, logs, and exemplars share the identical trace_id.
func InjectTraceHeaders(ctx context.Context, req *http.Request) {
	tc := logger.TraceContextFrom(ctx)
	if tc.CorrelationID == "" {
		tc.CorrelationID = uuid.NewString()
	}

	// Prefer active OpenTelemetry span context when present.
	otel.GetTextMapPropagator().Inject(ctx, propagation.HeaderCarrier(req.Header))
	sc := trace.SpanContextFromContext(ctx)
	if sc.IsValid() {
		tc.TraceID = sc.TraceID().String()
		tc.SpanID = sc.SpanID().String()
	} else {
		if tc.TraceID == "" {
			tc.TraceID = logger.NewTraceID()
		}
		if tc.SpanID == "" {
			tc.SpanID = logger.NewSpanID()
		}
		if req.Header.Get(HeaderTraceparent) == "" {
			req.Header.Set(HeaderTraceparent, logger.FormatTraceparent(tc.TraceID, tc.SpanID))
		}
	}

	req.Header.Set(HeaderCorrelationID, tc.CorrelationID)
	req.Header.Set(HeaderTraceID, tc.TraceID)
}

// ExtractTraceContext extracts or creates correlation and W3C trace context for an incoming HTTP request.
func ExtractTraceContext(r *http.Request) logger.TraceContext {
	corrID := strings.TrimSpace(r.Header.Get(HeaderCorrelationID))
	if corrID == "" {
		corrID = uuid.NewString()
	}

	traceID := ""
	if tid, _, ok := logger.ParseTraceparent(r.Header.Get(HeaderTraceparent)); ok {
		traceID = tid
	} else if rawTID := strings.TrimSpace(r.Header.Get(HeaderTraceID)); len(rawTID) == 32 {
		traceID = strings.ToLower(rawTID)
	}
	if traceID == "" {
		traceID = logger.NewTraceID()
	}

	// Each service hop generates its own span_id while preserving trace_id.
	return logger.TraceContext{
		TraceID:       traceID,
		SpanID:        logger.NewSpanID(),
		CorrelationID: corrID,
	}
}

// NormalizeRoute extracts a bounded, low-cardinality route template from Go 1.22+ ServeMux Pattern.
func NormalizeRoute(r *http.Request) string {
	pattern := strings.TrimSpace(r.Pattern)
	if pattern == "" {
		return "unmatched"
	}
	// Go ServeMux pattern may look like "GET /api/v1/orders/{id}"
	if idx := strings.IndexByte(pattern, ' '); idx != -1 && idx+1 < len(pattern) {
		return pattern[idx+1:]
	}
	return pattern
}

// Instrument wraps an HTTP handler with OpenTelemetry server spans, unified trace/correlation
// log context, request size limits, panic recovery, structured access logging, and
// low-cardinality Prometheus metrics with trace_id Exemplars.
func Instrument(
	next http.Handler,
	log *logger.Logger,
	metrics *telemetry.AppMetrics,
	maxBodyBytes int64,
) http.Handler {
	tracer := otel.Tracer("clm-http-server")

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()

		// Skip noisy access logs, business HTTP metrics, and Tempo spans for internal probe paths.
		isInternalProbe := r.URL.Path == "/metrics" || r.URL.Path == "/health" || r.URL.Path == "/ready"
		routeBucket := safePathBucket(r.URL.Path)

		ctx := r.Context()
		tc := ExtractTraceContext(r)

		var span trace.Span
		if !isInternalProbe {
			extractedCtx := otel.GetTextMapPropagator().Extract(ctx, propagation.HeaderCarrier(r.Header))
			ctx, span = tracer.Start(
				extractedCtx,
				r.Method+" "+routeBucket,
				trace.WithSpanKind(trace.SpanKindServer),
				trace.WithAttributes(
					attribute.String("http.request.method", r.Method),
					attribute.String("http.route", routeBucket),
					attribute.String("correlation.id", tc.CorrelationID),
				),
			)
			if sc := span.SpanContext(); sc.IsValid() {
				tc.TraceID = sc.TraceID().String()
				tc.SpanID = sc.SpanID().String()
			}
		}

		ctx = logger.WithTraceContext(ctx, tc)
		r = r.WithContext(ctx)

		w.Header().Set(HeaderCorrelationID, tc.CorrelationID)
		w.Header().Set(HeaderTraceparent, logger.FormatTraceparent(tc.TraceID, tc.SpanID))
		w.Header().Set(HeaderTraceID, tc.TraceID)

		if maxBodyBytes > 0 && r.Body != nil {
			r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
		}

		sr := &statusRecorder{ResponseWriter: w, statusCode: http.StatusOK}

		if !isInternalProbe && metrics != nil {
			metrics.HTTPRequestsInFlight.WithLabelValues(routeBucket).Inc()
			defer metrics.HTTPRequestsInFlight.WithLabelValues(routeBucket).Dec()
		}

		defer func() {
			if rec := recover(); rec != nil {
				sr.statusCode = http.StatusInternalServerError
				if span != nil {
					span.RecordError(fmt.Errorf("panic: %v", rec))
					span.SetStatus(codes.Error, "unhandled panic")
				}
				if metrics != nil {
					metrics.ApplicationErrorsTotal.WithLabelValues("panic").Inc()
				}
				if log != nil {
					log.Error(ctx, "unhandled panic in http handler", map[string]any{
						"panic":       fmt.Sprint(rec),
						"http_method": r.Method,
						"http_route":  NormalizeRoute(r),
					})
				}
				WriteJSON(sr, http.StatusInternalServerError, models.ErrorResponse{
					Error:         "internal server error",
					Code:          "INTERNAL_ERROR",
					CorrelationID: tc.CorrelationID,
					TraceID:       tc.TraceID,
				})
			}

			if isInternalProbe {
				return
			}

			duration := time.Since(start)
			route := NormalizeRoute(r)
			if route == "unmatched" {
				route = routeBucket
			}

			if span != nil {
				span.SetName(r.Method + " " + route)
				span.SetAttributes(
					attribute.String("http.route", route),
					attribute.Int("http.response.status_code", sr.statusCode),
				)
				if sr.statusCode >= 500 {
					span.SetStatus(codes.Error, http.StatusText(sr.statusCode))
				}
				span.End()
			}

			if metrics != nil {
				metrics.HTTPRequestsTotal.WithLabelValues(
					r.Method,
					route,
					telemetry.StatusCodeLabel(sr.statusCode),
					telemetry.StatusClass(sr.statusCode),
				).Inc()

				obs := metrics.HTTPRequestDurationSeconds.WithLabelValues(r.Method, route)
				ObserveWithTraceExemplar(ctx, obs, duration.Seconds())
			}

			if log != nil {
				meta := map[string]any{
					"http_method":    r.Method,
					"http_route":     route,
					"status_code":    sr.statusCode,
					"latency_ms":     float64(duration.Microseconds()) / 1000.0,
					"response_bytes": sr.bytes,
				}
				if sr.statusCode >= 500 {
					log.Error(ctx, "http request failed", meta)
				} else if sr.statusCode >= 400 {
					log.Warn(ctx, "http request rejected", meta)
				} else {
					log.Debug(ctx, "http request completed", meta)
				}
			}
		}()

		next.ServeHTTP(sr, r)
	})
}

// ObserveWithTraceExemplar records a Prometheus histogram observation and attaches
// a trace_id Exemplar when a valid sampled OpenTelemetry span is present in ctx.
func ObserveWithTraceExemplar(ctx context.Context, obs prometheus.Observer, val float64) {
	sc := trace.SpanContextFromContext(ctx)
	if sc.IsValid() && sc.IsSampled() {
		if exObs, ok := obs.(prometheus.ExemplarObserver); ok {
			exObs.ObserveWithExemplar(val, prometheus.Labels{"trace_id": sc.TraceID().String()})
			return
		}
	}
	obs.Observe(val)
}

func safePathBucket(path string) string {
	switch {
	case strings.HasPrefix(path, "/api/v1/orders/"):
		return "/api/v1/orders/{id}"
	case path == "/api/v1/orders":
		return "/api/v1/orders"
	case path == "/api/v1/payments":
		return "/api/v1/payments"
	case path == "/api/v1/inventory/reserve":
		return "/api/v1/inventory/reserve"
	case path == "/api/v1/inventory/release":
		return "/api/v1/inventory/release"
	case path == "/api/v1/logs":
		return "/api/v1/logs"
	default:
		return "other"
	}
}

// WriteJSON encodes payload as JSON with standard headers.
func WriteJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

// HealthHandler responds 200 OK for liveness checks.
func HealthHandler(service string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		WriteJSON(w, http.StatusOK, map[string]any{
			"status":  "ok",
			"service": service,
			"time":    time.Now().UTC().Format(time.RFC3339),
		})
	}
}

// ReadyCheck represents a dependency readiness probe.
type ReadyCheck func(ctx context.Context) error

// ReadyHandler executes all readiness checks with a bounded timeout.
func ReadyHandler(service string, checks map[string]ReadyCheck) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()

		details := make(map[string]string, len(checks))
		allOK := true
		for name, fn := range checks {
			if fn == nil {
				details[name] = "ok"
				continue
			}
			if err := fn(ctx); err != nil {
				allOK = false
				details[name] = err.Error()
			} else {
				details[name] = "ok"
			}
		}

		status := http.StatusOK
		state := "ready"
		if !allOK {
			status = http.StatusServiceUnavailable
			state = "not_ready"
		}
		WriteJSON(w, status, map[string]any{
			"status":  state,
			"service": service,
			"checks":  details,
			"time":    time.Now().UTC().Format(time.RFC3339),
		})
	}
}
