package main

import (
	"context"
	"encoding/json"
	"math/rand/v2"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/clm-platform/clm/internal/logger"
	"github.com/clm-platform/clm/internal/middleware"
	"github.com/clm-platform/clm/internal/models"
	"github.com/clm-platform/clm/internal/telemetry"
)

// PaymentConfig configures simulated payment gateway latency and faults.
type PaymentConfig struct {
	MinLatencyMs   int
	MaxLatencyMs   int
	FailureRate    float64
	TimeoutRate    float64
	TimeoutDelayMs int
	MaxBodyBytes   int64
}

// PaymentServer simulates an external payment authorization processor.
type PaymentServer struct {
	cfg      PaymentConfig
	log      *logger.Logger
	metrics  *telemetry.AppMetrics
	registry *prometheus.Registry
}

func NewPaymentServer(cfg PaymentConfig, log *logger.Logger, reg *prometheus.Registry) *PaymentServer {
	if cfg.MinLatencyMs < 0 {
		cfg.MinLatencyMs = 0
	}
	if cfg.MaxLatencyMs < cfg.MinLatencyMs {
		cfg.MaxLatencyMs = cfg.MinLatencyMs
	}
	if cfg.TimeoutDelayMs <= 0 {
		cfg.TimeoutDelayMs = 3500
	}
	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = 1 << 20
	}
	metrics := telemetry.NewAppMetrics(reg, "payment-service")
	return &PaymentServer{
		cfg:      cfg,
		log:      log,
		metrics:  metrics,
		registry: reg,
	}
}

func (s *PaymentServer) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/payments", s.handleAuthorize)
	mux.HandleFunc("GET /health", middleware.HealthHandler("payment-service"))
	mux.HandleFunc("GET /ready", middleware.ReadyHandler("payment-service", nil))
	mux.Handle("GET /metrics", telemetry.MetricsHandler(s.registry))
	return middleware.Instrument(mux, s.log, s.metrics, s.cfg.MaxBodyBytes)
}

func (s *PaymentServer) handleAuthorize(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	ctx := r.Context()
	tc := logger.TraceContextFrom(ctx)

	var req models.PaymentRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		s.metrics.ApplicationErrorsTotal.WithLabelValues("invalid_request").Inc()
		s.log.Warn(ctx, "invalid payment request payload", map[string]any{"error": err.Error()})
		middleware.WriteJSON(w, http.StatusBadRequest, models.ErrorResponse{
			Error:         "invalid JSON request body",
			Code:          "INVALID_PAYLOAD",
			CorrelationID: tc.CorrelationID,
			TraceID:       tc.TraceID,
		})
		return
	}

	req.OrderID = strings.TrimSpace(req.OrderID)
	req.CustomerID = strings.TrimSpace(req.CustomerID)
	if req.OrderID == "" || req.CustomerID == "" || req.AmountCents <= 0 {
		s.metrics.ApplicationErrorsTotal.WithLabelValues("validation_error").Inc()
		middleware.WriteJSON(w, http.StatusBadRequest, models.ErrorResponse{
			Error:         "order_id, customer_id, and positive amount_cents are required",
			Code:          "VALIDATION_ERROR",
			CorrelationID: tc.CorrelationID,
			TraceID:       tc.TraceID,
		})
		return
	}
	if req.Currency == "" {
		req.Currency = "IDR"
	}

	ctx = logger.WithOrderID(ctx, req.OrderID)
	span := trace.SpanFromContext(ctx)
	span.SetAttributes(
		attribute.String("order.id", req.OrderID),
		attribute.Int64("payment.amount_cents", req.AmountCents),
		attribute.String("payment.currency", req.Currency),
	)
	s.log.Debug(ctx, "authorizing payment", map[string]any{
		"amount_cents": req.AmountCents,
		"currency":     req.Currency,
	})

	// Simulate payment gateway timeout if requested or randomly triggered.
	if req.SimulateTimeout || (s.cfg.TimeoutRate > 0 && rand.Float64() < s.cfg.TimeoutRate) {
		delay := time.Duration(s.cfg.TimeoutDelayMs) * time.Millisecond
		if !sleepWithContext(ctx, delay) {
			s.metrics.BusinessOperationsTotal.WithLabelValues("authorize_payment", "client_cancelled").Inc()
			s.metrics.ApplicationErrorsTotal.WithLabelValues("payment_client_timeout").Inc()
			s.log.Error(ctx, "payment authorization aborted: caller deadline exceeded", map[string]any{
				"elapsed_ms": time.Since(start).Milliseconds(),
			})
			return
		}
		s.metrics.BusinessOperationsTotal.WithLabelValues("authorize_payment", "gateway_timeout").Inc()
		s.metrics.BusinessOperationDuration.WithLabelValues("authorize_payment").Observe(time.Since(start).Seconds())
		s.metrics.ApplicationErrorsTotal.WithLabelValues("payment_gateway_timeout").Inc()
		s.log.Error(ctx, "payment gateway timed out", map[string]any{
			"amount_cents": req.AmountCents,
			"currency":     req.Currency,
			"elapsed_ms":   time.Since(start).Milliseconds(),
		})
		span.SetAttributes(attribute.String("payment.status", "TIMEOUT"))
		span.SetStatus(codes.Error, "upstream payment gateway timeout")
		middleware.WriteJSON(w, http.StatusGatewayTimeout, models.PaymentResponse{
			OrderID:       req.OrderID,
			Status:        "TIMEOUT",
			FailureReason: "upstream payment gateway timeout",
			ProcessedInMs: time.Since(start).Milliseconds(),
		})
		return
	}

	// Simulate realistic processing latency.
	if delay := s.processingDelay(); delay > 0 {
		if !sleepWithContext(ctx, delay) {
			s.metrics.BusinessOperationsTotal.WithLabelValues("authorize_payment", "client_cancelled").Inc()
			return
		}
	}

	// Simulate payment decline/failure if requested or randomly triggered.
	if req.SimulateFailure || (s.cfg.FailureRate > 0 && rand.Float64() < s.cfg.FailureRate) {
		s.metrics.BusinessOperationsTotal.WithLabelValues("authorize_payment", "declined").Inc()
		s.metrics.BusinessOperationDuration.WithLabelValues("authorize_payment").Observe(time.Since(start).Seconds())
		s.metrics.ApplicationErrorsTotal.WithLabelValues("payment_declined").Inc()
		s.log.Error(ctx, "payment authorization declined", map[string]any{
			"amount_cents": req.AmountCents,
			"currency":     req.Currency,
			"reason":       "insufficient_funds_or_issuer_decline",
			"elapsed_ms":   time.Since(start).Milliseconds(),
		})
		span.SetAttributes(attribute.String("payment.status", "DECLINED"))
		span.SetStatus(codes.Error, "payment declined by issuer")
		middleware.WriteJSON(w, http.StatusPaymentRequired, models.PaymentResponse{
			OrderID:       req.OrderID,
			Status:        "DECLINED",
			FailureReason: "payment declined by issuer",
			ProcessedInMs: time.Since(start).Milliseconds(),
		})
		return
	}

	paymentID := "pay-" + uuid.NewString()
	elapsed := time.Since(start)
	s.metrics.BusinessOperationsTotal.WithLabelValues("authorize_payment", "success").Inc()
	s.metrics.BusinessOperationDuration.WithLabelValues("authorize_payment").Observe(elapsed.Seconds())
	s.log.Audit(ctx, "payment authorized", map[string]any{
		"payment_id":   paymentID,
		"amount_cents": req.AmountCents,
		"currency":     req.Currency,
		"elapsed_ms":   elapsed.Milliseconds(),
	})

	span.SetAttributes(
		attribute.String("payment.status", "AUTHORIZED"),
		attribute.String("payment.id", paymentID),
	)
	middleware.WriteJSON(w, http.StatusOK, models.PaymentResponse{
		PaymentID:     paymentID,
		OrderID:       req.OrderID,
		Status:        "AUTHORIZED",
		ProcessedInMs: elapsed.Milliseconds(),
	})
}

func (s *PaymentServer) processingDelay() time.Duration {
	if s.cfg.MaxLatencyMs <= 0 {
		return 0
	}
	span := s.cfg.MaxLatencyMs - s.cfg.MinLatencyMs
	ms := s.cfg.MinLatencyMs
	if span > 0 {
		ms += rand.IntN(span + 1)
	}
	return time.Duration(ms) * time.Millisecond
}

func sleepWithContext(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
