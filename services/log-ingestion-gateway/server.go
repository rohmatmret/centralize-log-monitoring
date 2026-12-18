package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/clm-platform/clm/internal/logger"
	"github.com/clm-platform/clm/internal/messaging"
	"github.com/clm-platform/clm/internal/middleware"
	"github.com/clm-platform/clm/internal/models"
	"github.com/clm-platform/clm/internal/telemetry"
)

// GatewayConfig configures HTTP bounds, backpressure, and RabbitMQ publish retries.
type GatewayConfig struct {
	Environment       string
	MaxBodyBytes      int64
	MaxInFlight       int
	PublishTimeout    time.Duration
	PublishMaxRetries int
}

// GatewayServer implements the HTTP-to-AMQP log ingestion gateway.
type GatewayServer struct {
	cfg       GatewayConfig
	publisher messaging.Publisher
	log       *logger.Logger
	metrics   *telemetry.GatewayMetrics
	registry  *prometheus.Registry
	sem       chan struct{}
}

func NewGatewayServer(cfg GatewayConfig, publisher messaging.Publisher, log *logger.Logger, reg *prometheus.Registry) *GatewayServer {
	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = 5 << 20 // 5 MiB
	}
	if cfg.MaxInFlight <= 0 {
		cfg.MaxInFlight = 64
	}
	if cfg.PublishTimeout <= 0 {
		cfg.PublishTimeout = 5 * time.Second
	}
	if cfg.PublishMaxRetries <= 0 {
		cfg.PublishMaxRetries = 3
	}
	if cfg.Environment == "" {
		cfg.Environment = "local"
	}

	return &GatewayServer{
		cfg:       cfg,
		publisher: publisher,
		log:       log,
		metrics:   telemetry.NewGatewayMetrics(reg),
		registry:  reg,
		sem:       make(chan struct{}, cfg.MaxInFlight),
	}
}

func (s *GatewayServer) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/logs", s.handleIngestLogs)
	mux.HandleFunc("GET /health", middleware.HealthHandler("log-ingestion-gateway"))
	mux.HandleFunc("GET /ready", middleware.ReadyHandler("log-ingestion-gateway", map[string]middleware.ReadyCheck{
		"rabbitmq": s.publisher.Ready,
	}))
	mux.Handle("GET /metrics", telemetry.MetricsHandler(s.registry))
	return mux
}

func (s *GatewayServer) handleIngestLogs(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	ctx, span := otel.Tracer("log-ingestion-gateway").Start(
		r.Context(),
		"POST /api/v1/logs",
		trace.WithSpanKind(trace.SpanKindServer),
		trace.WithAttributes(attribute.String("http.route", "/api/v1/logs")),
	)
	defer span.End()

	// Bounded concurrency / backpressure: immediately shed load with retriable 503
	// so Fluent Bit buffers to filesystem instead of exhausting gateway memory.
	select {
	case s.sem <- struct{}{}:
		s.metrics.IngestionInFlight.Inc()
		defer func() {
			<-s.sem
			s.metrics.IngestionInFlight.Dec()
		}()
	default:
		s.metrics.IngestionRequestsTotal.WithLabelValues("503", "overloaded").Inc()
		s.metrics.IngestionRequestDuration.WithLabelValues("overloaded").Observe(time.Since(start).Seconds())
		w.Header().Set("Retry-After", "1")
		middleware.WriteJSON(w, http.StatusServiceUnavailable, models.ErrorResponse{
			Error: "ingestion gateway saturated; retry later",
			Code:  "BACKPRESSURE_LIMIT",
		})
		return
	}

	limited := http.MaxBytesReader(w, r.Body, s.cfg.MaxBodyBytes)
	body, err := io.ReadAll(limited)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			s.metrics.IngestionRequestsTotal.WithLabelValues("413", "payload_too_large").Inc()
			s.metrics.IngestionRequestDuration.WithLabelValues("payload_too_large").Observe(time.Since(start).Seconds())
			middleware.WriteJSON(w, http.StatusRequestEntityTooLarge, models.ErrorResponse{
				Error: "request payload exceeds maximum allowed size",
				Code:  "PAYLOAD_TOO_LARGE",
			})
			return
		}
		s.metrics.IngestionRequestsTotal.WithLabelValues("400", "read_error").Inc()
		s.metrics.IngestionRequestDuration.WithLabelValues("read_error").Observe(time.Since(start).Seconds())
		middleware.WriteJSON(w, http.StatusBadRequest, models.ErrorResponse{
			Error: "failed to read request body",
			Code:  "READ_ERROR",
		})
		return
	}

	rawRecords, err := ParsePayload(body)
	if err != nil {
		s.metrics.IngestionRequestsTotal.WithLabelValues("400", "invalid_json").Inc()
		s.metrics.IngestionRequestDuration.WithLabelValues("invalid_json").Observe(time.Since(start).Seconds())
		s.log.Warn(ctx, "rejected malformed log ingestion payload", map[string]any{"error": err.Error()})
		middleware.WriteJSON(w, http.StatusBadRequest, models.ErrorResponse{
			Error: err.Error(),
			Code:  "INVALID_PAYLOAD",
		})
		return
	}

	validEvents := make([]models.LogEvent, 0, len(rawRecords))
	outbound := make([]messaging.OutboundMessage, 0, len(rawRecords))
	invalidCount := 0
	var firstValidationErr string

	for _, rec := range rawRecords {
		ev, err := NormalizeRecord(rec, s.cfg.Environment)
		if err != nil {
			invalidCount++
			if firstValidationErr == "" {
				firstValidationErr = err.Error()
			}
			s.metrics.IngestionRecordsTotal.WithLabelValues("unknown", "unknown", "invalid").Inc()
			continue
		}

		payload, err := json.Marshal(ev)
		if err != nil {
			invalidCount++
			s.metrics.IngestionRecordsTotal.WithLabelValues(ev.ServiceName, string(ev.Level), "marshal_error").Inc()
			continue
		}

		validEvents = append(validEvents, ev)
		outbound = append(outbound, messaging.OutboundMessage{
			Exchange:   messaging.ExchangeLogs,
			RoutingKey: ev.RoutingKey(),
			MessageID:  ev.EventID,
			Timestamp:  ev.Timestamp,
			Body:       payload,
		})
	}

	if len(outbound) == 0 {
		s.metrics.IngestionRequestsTotal.WithLabelValues("400", "validation_failed").Inc()
		s.metrics.IngestionRequestDuration.WithLabelValues("validation_failed").Observe(time.Since(start).Seconds())
		middleware.WriteJSON(w, http.StatusBadRequest, models.ErrorResponse{
			Error: "all log records failed validation: " + firstValidationErr,
			Code:  "VALIDATION_FAILED",
		})
		return
	}

	// Publish to RabbitMQ with bounded retries and publisher confirms.
	// Never return HTTP 2xx until the broker confirms every message in the batch.
	pubCtx, cancel := context.WithTimeout(ctx, s.cfg.PublishTimeout)
	defer cancel()

	pubCtx, pubSpan := otel.Tracer("log-ingestion-gateway").Start(
		pubCtx,
		"rabbitmq.publish_batch",
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(
			attribute.String("peer.service", "rabbitmq"),
			attribute.String("messaging.system", "rabbitmq"),
			attribute.String("messaging.destination.name", messaging.ExchangeLogs),
			attribute.Int("log.batch_size", len(outbound)),
		),
	)

	var pubErr error
	backoff := 75 * time.Millisecond
	for attempt := 1; attempt <= s.cfg.PublishMaxRetries; attempt++ {
		pubErr = s.publisher.PublishBatch(pubCtx, outbound)
		if pubErr == nil {
			break
		}
		if attempt < s.cfg.PublishMaxRetries {
			select {
			case <-pubCtx.Done():
				pubErr = pubCtx.Err()
				attempt = s.cfg.PublishMaxRetries
			case <-time.After(backoff):
				backoff *= 2
			}
		}
	}

	if pubErr != nil {
		pubSpan.RecordError(pubErr)
		pubSpan.SetStatus(codes.Error, pubErr.Error())
		pubSpan.End()
		span.RecordError(pubErr)
		span.SetStatus(codes.Error, "rabbitmq publish failed")
		s.metrics.RabbitMQPublishErrorsTotal.WithLabelValues("publish_confirm_failed").Inc()
		s.metrics.IngestionRequestsTotal.WithLabelValues("503", "broker_unavailable").Inc()
		middleware.ObserveWithTraceExemplar(ctx, s.metrics.IngestionRequestDuration.WithLabelValues("broker_unavailable"), time.Since(start).Seconds())
		for _, ev := range validEvents {
			s.metrics.IngestionRecordsTotal.WithLabelValues(ev.ServiceName, string(ev.Level), "broker_error").Inc()
		}
		s.log.Error(ctx, "failed to publish log batch to rabbitmq", map[string]any{
			"batch_size": len(outbound),
			"error":      pubErr.Error(),
		})
		w.Header().Set("Retry-After", "1")
		middleware.WriteJSON(w, http.StatusServiceUnavailable, models.ErrorResponse{
			Error: "message broker unavailable; retry required",
			Code:  "BROKER_UNAVAILABLE",
		})
		return
	}

	pubSpan.End()
	span.SetAttributes(
		attribute.Int("log.accepted", len(validEvents)),
		attribute.Int("log.rejected", invalidCount),
	)
	for _, ev := range validEvents {
		s.metrics.RabbitMQPublishSuccessTotal.WithLabelValues(ev.RoutingKey()).Inc()
		s.metrics.IngestionRecordsTotal.WithLabelValues(ev.ServiceName, string(ev.Level), "accepted").Inc()
	}
	s.metrics.IngestionRequestsTotal.WithLabelValues("200", "accepted").Inc()
	middleware.ObserveWithTraceExemplar(ctx, s.metrics.IngestionRequestDuration.WithLabelValues("accepted"), time.Since(start).Seconds())

	if invalidCount > 0 {
		s.log.Warn(ctx, "ingested batch with some invalid records skipped", map[string]any{
			"accepted": len(validEvents),
			"invalid":  invalidCount,
			"sample":   firstValidationErr,
		})
	}

	middleware.WriteJSON(w, http.StatusOK, map[string]any{
		"status":   "accepted",
		"accepted": len(validEvents),
		"rejected": invalidCount,
	})
}
