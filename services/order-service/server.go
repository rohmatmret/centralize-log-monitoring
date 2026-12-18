package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/clm-platform/clm/internal/logger"
	"github.com/clm-platform/clm/internal/middleware"
	"github.com/clm-platform/clm/internal/models"
	"github.com/clm-platform/clm/internal/telemetry"
)

// OrderConfig configures OrderServer downstream URLs and bounds.
type OrderConfig struct {
	InventoryBaseURL string
	PaymentBaseURL   string
	HTTPTimeout      time.Duration
	MaxInMemory      int
	MaxBodyBytes     int64
}

// OrderServer coordinates order creation, inventory reservation, payment authorization,
// and saga compensation when payment fails.
type OrderServer struct {
	cfg        OrderConfig
	log        *logger.Logger
	metrics    *telemetry.AppMetrics
	registry   *prometheus.Registry
	httpClient *http.Client

	mu         sync.RWMutex
	orders     map[string]*models.Order
	orderQueue []string
}

func NewOrderServer(cfg OrderConfig, log *logger.Logger, reg *prometheus.Registry) *OrderServer {
	if cfg.HTTPTimeout <= 0 {
		cfg.HTTPTimeout = 5 * time.Second
	}
	if cfg.MaxInMemory <= 0 {
		cfg.MaxInMemory = 50000
	}
	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = 1 << 20
	}
	cfg.InventoryBaseURL = strings.TrimRight(cfg.InventoryBaseURL, "/")
	cfg.PaymentBaseURL = strings.TrimRight(cfg.PaymentBaseURL, "/")

	transport := &http.Transport{
		MaxIdleConns:        256,
		MaxIdleConnsPerHost: 128,
		IdleConnTimeout:     60 * time.Second,
	}

	return &OrderServer{
		cfg:      cfg,
		log:      log,
		metrics:  telemetry.NewAppMetrics(reg, "order-service"),
		registry: reg,
		httpClient: &http.Client{
			Timeout:   cfg.HTTPTimeout,
			Transport: transport,
		},
		orders:     make(map[string]*models.Order, 1024),
		orderQueue: make([]string, 0, 1024),
	}
}

func (s *OrderServer) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/orders", s.handleCreateOrder)
	mux.HandleFunc("GET /api/v1/orders/{id}", s.handleGetOrder)
	mux.HandleFunc("GET /health", middleware.HealthHandler("order-service"))
	mux.HandleFunc("GET /ready", middleware.ReadyHandler("order-service", map[string]middleware.ReadyCheck{
		"inventory-service": s.checkDownstream(s.cfg.InventoryBaseURL + "/health"),
		"payment-service":   s.checkDownstream(s.cfg.PaymentBaseURL + "/health"),
	}))
	mux.Handle("GET /metrics", telemetry.MetricsHandler(s.registry))
	return middleware.Instrument(mux, s.log, s.metrics, s.cfg.MaxBodyBytes)
}

func (s *OrderServer) checkDownstream(url string) middleware.ReadyCheck {
	return func(ctx context.Context) error {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return err
		}
		resp, err := s.httpClient.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		_, _ = io.Copy(io.Discard, resp.Body)
		if resp.StatusCode != http.StatusOK {
			return fmt.Errorf("unexpected status %d", resp.StatusCode)
		}
		return nil
	}
}

func (s *OrderServer) handleCreateOrder(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	ctx := r.Context()
	tc := logger.TraceContextFrom(ctx)

	var req models.CreateOrderRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		s.metrics.ApplicationErrorsTotal.WithLabelValues("invalid_request").Inc()
		s.log.Warn(ctx, "invalid create order payload", map[string]any{"error": err.Error()})
		middleware.WriteJSON(w, http.StatusBadRequest, models.ErrorResponse{
			Error:         "invalid JSON request body",
			Code:          "INVALID_PAYLOAD",
			CorrelationID: tc.CorrelationID,
			TraceID:       tc.TraceID,
		})
		return
	}

	req.CustomerID = strings.TrimSpace(req.CustomerID)
	if req.CustomerID == "" || len(req.Items) == 0 || req.AmountCents <= 0 {
		s.metrics.ApplicationErrorsTotal.WithLabelValues("validation_error").Inc()
		middleware.WriteJSON(w, http.StatusBadRequest, models.ErrorResponse{
			Error:         "customer_id, non-empty items, and positive amount_cents are required",
			Code:          "VALIDATION_ERROR",
			CorrelationID: tc.CorrelationID,
			TraceID:       tc.TraceID,
		})
		return
	}
	if req.Currency == "" {
		req.Currency = "IDR"
	}

	now := time.Now().UTC()
	orderID := "ord-" + uuid.NewString()
	ctx = logger.WithOrderID(ctx, orderID)

	rootSpan := trace.SpanFromContext(ctx)
	rootSpan.SetAttributes(
		attribute.String("order.id", orderID),
		attribute.String("order.customer_id", req.CustomerID),
		attribute.Int64("order.amount_cents", req.AmountCents),
		attribute.String("order.currency", req.Currency),
	)

	order := &models.Order{
		OrderID:       orderID,
		CustomerID:    req.CustomerID,
		Items:         req.Items,
		AmountCents:   req.AmountCents,
		Currency:      req.Currency,
		Status:        models.OrderStatusPending,
		CorrelationID: tc.CorrelationID,
		TraceID:       tc.TraceID,
		CreatedAt:     now,
		UpdatedAt:     now,
	}
	s.saveOrder(order)

	s.log.Info(ctx, "order received", map[string]any{
		"item_count":   len(req.Items),
		"amount_cents": req.AmountCents,
		"currency":     req.Currency,
	})

	// Step 1: Reserve inventory
	invStatus, invErr := s.callInventoryReserve(ctx, models.ReserveInventoryRequest{
		OrderID: orderID,
		Items:   req.Items,
	})
	if invErr != nil {
		order.Status = models.OrderStatusInventoryFailed
		order.FailureReason = invErr.Error()
		order.UpdatedAt = time.Now().UTC()
		s.saveOrder(order)

		httpCode := http.StatusBadGateway
		outcome := "inventory_error"
		if invStatus == http.StatusConflict {
			httpCode = http.StatusConflict
			outcome = "inventory_conflict"
		}
		s.metrics.BusinessOperationsTotal.WithLabelValues("create_order", outcome).Inc()
		s.metrics.BusinessOperationDuration.WithLabelValues("create_order").Observe(time.Since(start).Seconds())
		s.metrics.ApplicationErrorsTotal.WithLabelValues(outcome).Inc()
		s.log.Error(ctx, "order failed during inventory reservation", map[string]any{
			"failure_reason": invErr.Error(),
			"downstream_status": invStatus,
		})
		s.log.Audit(ctx, "order transitioned to INVENTORY_FAILED", map[string]any{
			"status": string(order.Status),
		})

		rootSpan.RecordError(invErr)
		rootSpan.SetStatus(codes.Error, "inventory reservation failed")
		rootSpan.SetAttributes(attribute.String("order.status", string(order.Status)))
		middleware.WriteJSON(w, httpCode, order)
		return
	}

	order.Status = models.OrderStatusInventoryReserved
	order.UpdatedAt = time.Now().UTC()
	s.saveOrder(order)

	// Step 2: Authorize payment
	payResp, payStatus, payErr := s.callPaymentAuthorize(ctx, models.PaymentRequest{
		OrderID:         orderID,
		CustomerID:      req.CustomerID,
		AmountCents:     req.AmountCents,
		Currency:        req.Currency,
		SimulateFailure: req.SimulatePaymentFailure,
		SimulateTimeout: req.SimulatePaymentTimeout,
	})
	if payErr != nil {
		// Step 2b: Saga compensation - release reserved inventory using detached bounded context.
		rootSpan.AddEvent("saga.inventory_compensation_triggered", trace.WithAttributes(
			attribute.String("order.id", orderID),
			attribute.String("reason", payErr.Error()),
		))
		compCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		if relErr := s.callInventoryRelease(compCtx, models.ReleaseInventoryRequest{
			OrderID: orderID,
			Reason:  payErr.Error(),
		}); relErr != nil {
			s.metrics.ApplicationErrorsTotal.WithLabelValues("inventory_compensation_failed").Inc()
			s.log.Error(ctx, "failed to compensate inventory after payment failure", map[string]any{
				"compensation_error": relErr.Error(),
			})
		}

		httpCode := http.StatusBadGateway
		outcome := "payment_error"
		order.Status = models.OrderStatusPaymentFailed
		if payStatus == http.StatusGatewayTimeout || errors.Is(payErr, context.DeadlineExceeded) {
			httpCode = http.StatusGatewayTimeout
			outcome = "payment_timeout"
			order.Status = models.OrderStatusPaymentTimeout
		} else if payStatus == http.StatusPaymentRequired {
			httpCode = http.StatusPaymentRequired
			outcome = "payment_declined"
		}
		order.FailureReason = payErr.Error()
		order.UpdatedAt = time.Now().UTC()
		s.saveOrder(order)

		s.metrics.BusinessOperationsTotal.WithLabelValues("create_order", outcome).Inc()
		s.metrics.BusinessOperationDuration.WithLabelValues("create_order").Observe(time.Since(start).Seconds())
		s.metrics.ApplicationErrorsTotal.WithLabelValues(outcome).Inc()
		s.log.Error(ctx, "order failed during payment authorization", map[string]any{
			"failure_reason":    payErr.Error(),
			"downstream_status": payStatus,
			"compensated":       true,
		})
		s.log.Audit(ctx, "order failed after payment error and inventory release", map[string]any{
			"status": string(order.Status),
		})

		rootSpan.RecordError(payErr)
		rootSpan.SetStatus(codes.Error, "payment authorization failed")
		rootSpan.SetAttributes(attribute.String("order.status", string(order.Status)))
		middleware.WriteJSON(w, httpCode, order)
		return
	}

	// Step 3: Confirm order
	order.Status = models.OrderStatusConfirmed
	order.PaymentID = payResp.PaymentID
	order.UpdatedAt = time.Now().UTC()
	s.saveOrder(order)

	elapsed := time.Since(start)
	s.metrics.BusinessOperationsTotal.WithLabelValues("create_order", "confirmed").Inc()
	s.metrics.BusinessOperationDuration.WithLabelValues("create_order").Observe(elapsed.Seconds())
	s.log.Audit(ctx, "order confirmed", map[string]any{
		"status":       string(order.Status),
		"payment_id":   order.PaymentID,
		"amount_cents": order.AmountCents,
		"currency":     order.Currency,
		"latency_ms":   float64(elapsed.Microseconds()) / 1000.0,
	})

	rootSpan.SetAttributes(
		attribute.String("order.status", string(order.Status)),
		attribute.String("payment.id", order.PaymentID),
	)
	middleware.WriteJSON(w, http.StatusCreated, order)
}

func (s *OrderServer) handleGetOrder(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	tc := logger.TraceContextFrom(ctx)
	orderID := strings.TrimSpace(r.PathValue("id"))
	ctx = logger.WithOrderID(ctx, orderID)

	order, ok := s.getOrder(orderID)
	if !ok {
		s.log.Warn(ctx, "order not found", nil)
		middleware.WriteJSON(w, http.StatusNotFound, models.ErrorResponse{
			Error:         "order not found",
			Code:          "ORDER_NOT_FOUND",
			CorrelationID: tc.CorrelationID,
			TraceID:       tc.TraceID,
		})
		return
	}

	s.log.Debug(ctx, "order retrieved", map[string]any{"status": string(order.Status)})
	middleware.WriteJSON(w, http.StatusOK, order)
}

func (s *OrderServer) callInventoryReserve(ctx context.Context, payload models.ReserveInventoryRequest) (int, error) {
	status, body, err := s.doJSONPost(ctx, "inventory.reserve", "inventory-service", s.cfg.InventoryBaseURL+"/api/v1/inventory/reserve", payload)
	if err != nil {
		return status, err
	}
	if status != http.StatusOK {
		return status, extractDownstreamError("inventory reserve", status, body)
	}
	return status, nil
}

func (s *OrderServer) callInventoryRelease(ctx context.Context, payload models.ReleaseInventoryRequest) error {
	status, body, err := s.doJSONPost(ctx, "inventory.release", "inventory-service", s.cfg.InventoryBaseURL+"/api/v1/inventory/release", payload)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return extractDownstreamError("inventory release", status, body)
	}
	return nil
}

func (s *OrderServer) callPaymentAuthorize(ctx context.Context, payload models.PaymentRequest) (models.PaymentResponse, int, error) {
	var out models.PaymentResponse
	status, body, err := s.doJSONPost(ctx, "payment.authorize", "payment-service", s.cfg.PaymentBaseURL+"/api/v1/payments", payload)
	if err != nil {
		return out, status, err
	}
	_ = json.Unmarshal(body, &out)
	if status != http.StatusOK {
		if out.FailureReason != "" {
			return out, status, errors.New(out.FailureReason)
		}
		return out, status, extractDownstreamError("payment authorize", status, body)
	}
	return out, status, nil
}

func (s *OrderServer) doJSONPost(ctx context.Context, spanName, peerService, url string, payload any) (int, []byte, error) {
	ctx, span := otel.Tracer("order-service").Start(
		ctx,
		spanName,
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(
			attribute.String("peer.service", peerService),
			attribute.String("http.request.method", http.MethodPost),
			attribute.String("url.full", url),
			attribute.String("order.id", logger.OrderIDFrom(ctx)),
		),
	)
	defer span.End()

	data, err := json.Marshal(payload)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return 0, nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(data))
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return 0, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	middleware.InjectTraceHeaders(ctx, req)

	resp, err := s.httpClient.Do(req)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return 0, nil, err
	}
	defer resp.Body.Close()

	span.SetAttributes(attribute.Int("http.response.status_code", resp.StatusCode))
	if resp.StatusCode >= 400 {
		span.SetStatus(codes.Error, fmt.Sprintf("downstream http %d", resp.StatusCode))
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return resp.StatusCode, nil, err
	}
	return resp.StatusCode, body, nil
}

func extractDownstreamError(op string, status int, body []byte) error {
	var errResp models.ErrorResponse
	if err := json.Unmarshal(body, &errResp); err == nil && errResp.Error != "" {
		return fmt.Errorf("%s failed (%d): %s", op, status, errResp.Error)
	}
	return fmt.Errorf("%s failed with status %d", op, status)
}

func (s *OrderServer) saveOrder(order *models.Order) {
	copied := *order
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.orders[order.OrderID]; !exists {
		if len(s.orderQueue) >= s.cfg.MaxInMemory {
			evict := s.orderQueue[0]
			s.orderQueue = s.orderQueue[1:]
			delete(s.orders, evict)
		}
		s.orderQueue = append(s.orderQueue, order.OrderID)
	}
	s.orders[order.OrderID] = &copied
}

func (s *OrderServer) getOrder(orderID string) (*models.Order, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	o, ok := s.orders[orderID]
	if !ok {
		return nil, false
	}
	copied := *o
	return &copied, true
}
