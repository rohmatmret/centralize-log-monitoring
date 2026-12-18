package main

import (
	"context"
	"encoding/json"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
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

type reservationRecord struct {
	ReservationID string
	Items         []models.OrderItem
	Released      bool
}

// InventoryServer manages SKU stock validation, reservation, and release.
type InventoryServer struct {
	log             *logger.Logger
	metrics         *telemetry.AppMetrics
	registry        *prometheus.Registry
	conflictRate    float64
	maxReservations int
	maxBodyBytes    int64

	mu               sync.Mutex
	stock            map[string]int
	reservations     map[string]*reservationRecord
	reservationOrder []string
}

// InventoryConfig configures InventoryServer behavior.
type InventoryConfig struct {
	ConflictRate    float64
	MaxReservations int
	MaxBodyBytes    int64
}

func NewInventoryServer(cfg InventoryConfig, log *logger.Logger, reg *prometheus.Registry) *InventoryServer {
	if cfg.MaxReservations <= 0 {
		cfg.MaxReservations = 50000
	}
	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = 1 << 20
	}
	metrics := telemetry.NewAppMetrics(reg, "inventory-service")
	return &InventoryServer{
		log:             log,
		metrics:         metrics,
		registry:        reg,
		conflictRate:    cfg.ConflictRate,
		maxReservations: cfg.MaxReservations,
		maxBodyBytes:    cfg.MaxBodyBytes,
		stock: map[string]int{
			"SKU-MILK-1L":      10000000,
			"SKU-RICE-5KG":     10000000,
			"SKU-EGGS-12":      10000000,
			"SKU-CHICKEN-1KG":  10000000,
			"SKU-WATER-1500ML": 10000000,
			"SKU-COFFEE-200G":  10000000,
			"SKU-LOW-STOCK":    2,
			"SKU-OUT-OF-STOCK": 0,
			"SKU-CONFLICT":     100000,
		},
		reservations:     make(map[string]*reservationRecord, 1024),
		reservationOrder: make([]string, 0, 1024),
	}
}

func (s *InventoryServer) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/inventory/reserve", s.handleReserve)
	mux.HandleFunc("POST /api/v1/inventory/release", s.handleRelease)
	mux.HandleFunc("GET /health", middleware.HealthHandler("inventory-service"))
	mux.HandleFunc("GET /ready", middleware.ReadyHandler("inventory-service", nil))
	mux.Handle("GET /metrics", telemetry.MetricsHandler(s.registry))
	return middleware.Instrument(mux, s.log, s.metrics, s.maxBodyBytes)
}

func (s *InventoryServer) handleReserve(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	ctx := r.Context()
	tc := logger.TraceContextFrom(ctx)

	var req models.ReserveInventoryRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		s.metrics.ApplicationErrorsTotal.WithLabelValues("invalid_request").Inc()
		s.log.Warn(ctx, "invalid inventory reserve payload", map[string]any{"error": err.Error()})
		middleware.WriteJSON(w, http.StatusBadRequest, models.ErrorResponse{
			Error:         "invalid JSON request body",
			Code:          "INVALID_PAYLOAD",
			CorrelationID: tc.CorrelationID,
			TraceID:       tc.TraceID,
		})
		return
	}

	req.OrderID = strings.TrimSpace(req.OrderID)
	if req.OrderID == "" || len(req.Items) == 0 {
		s.metrics.ApplicationErrorsTotal.WithLabelValues("validation_error").Inc()
		middleware.WriteJSON(w, http.StatusBadRequest, models.ErrorResponse{
			Error:         "order_id and at least one item are required",
			Code:          "VALIDATION_ERROR",
			CorrelationID: tc.CorrelationID,
			TraceID:       tc.TraceID,
		})
		return
	}
	ctx = logger.WithOrderID(ctx, req.OrderID)
	span := trace.SpanFromContext(ctx)
	span.SetAttributes(
		attribute.String("order.id", req.OrderID),
		attribute.Int("inventory.item_count", len(req.Items)),
	)

	for _, item := range req.Items {
		if strings.TrimSpace(item.SKU) == "" || item.Quantity <= 0 {
			s.metrics.ApplicationErrorsTotal.WithLabelValues("validation_error").Inc()
			middleware.WriteJSON(w, http.StatusBadRequest, models.ErrorResponse{
				Error:         "each item requires a non-empty sku and positive quantity",
				Code:          "VALIDATION_ERROR",
				CorrelationID: tc.CorrelationID,
				TraceID:       tc.TraceID,
			})
			return
		}
		if item.SKU == "SKU-CONFLICT" {
			s.writeConflict(w, ctx, item.SKU, start)
			return
		}
	}

	if s.conflictRate > 0 && rand.Float64() < s.conflictRate {
		s.writeConflict(w, ctx, req.Items[0].SKU, start)
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	// Idempotent reserve if already reserved for this order_id.
	if existing, ok := s.reservations[req.OrderID]; ok && !existing.Released {
		s.metrics.BusinessOperationsTotal.WithLabelValues("reserve_inventory", "idempotent_hit").Inc()
		s.metrics.BusinessOperationDuration.WithLabelValues("reserve_inventory").Observe(time.Since(start).Seconds())
		s.log.Info(ctx, "inventory reservation already exists (idempotent)", map[string]any{
			"reservation_id": existing.ReservationID,
		})
		middleware.WriteJSON(w, http.StatusOK, models.InventoryResponse{
			OrderID:       req.OrderID,
			Status:        "RESERVED",
			ReservationID: existing.ReservationID,
		})
		return
	}

	// Validate all requested SKUs atomically before mutating stock.
	for _, item := range req.Items {
		avail, exists := s.stock[item.SKU]
		if !exists {
			s.metrics.BusinessOperationsTotal.WithLabelValues("reserve_inventory", "sku_not_found").Inc()
			s.metrics.BusinessOperationDuration.WithLabelValues("reserve_inventory").Observe(time.Since(start).Seconds())
			s.log.Warn(ctx, "inventory sku not found", map[string]any{
				"sku": item.SKU,
			})
			middleware.WriteJSON(w, http.StatusConflict, models.ErrorResponse{
				Error:         "unknown SKU: " + item.SKU,
				Code:          "SKU_NOT_FOUND",
				CorrelationID: tc.CorrelationID,
				TraceID:       tc.TraceID,
			})
			return
		}
		if avail < item.Quantity {
			s.metrics.BusinessOperationsTotal.WithLabelValues("reserve_inventory", "insufficient_stock").Inc()
			s.metrics.BusinessOperationDuration.WithLabelValues("reserve_inventory").Observe(time.Since(start).Seconds())
			s.log.Warn(ctx, "insufficient stock for reservation", map[string]any{
				"sku":       item.SKU,
				"requested": item.Quantity,
				"available": avail,
			})
			middleware.WriteJSON(w, http.StatusConflict, models.ErrorResponse{
				Error:         "insufficient stock for SKU: " + item.SKU,
				Code:          "INSUFFICIENT_STOCK",
				CorrelationID: tc.CorrelationID,
				TraceID:       tc.TraceID,
			})
			return
		}
	}

	for _, item := range req.Items {
		s.stock[item.SKU] -= item.Quantity
	}

	resID := "res-" + uuid.NewString()
	copied := make([]models.OrderItem, len(req.Items))
	copy(copied, req.Items)
	s.saveReservationLocked(req.OrderID, &reservationRecord{
		ReservationID: resID,
		Items:         copied,
	})

	s.metrics.BusinessOperationsTotal.WithLabelValues("reserve_inventory", "success").Inc()
	s.metrics.BusinessOperationDuration.WithLabelValues("reserve_inventory").Observe(time.Since(start).Seconds())
	s.log.Info(ctx, "inventory reserved", map[string]any{
		"reservation_id": resID,
		"item_count":     len(req.Items),
		"primary_sku":    req.Items[0].SKU,
	})

	span.SetAttributes(
		attribute.String("inventory.status", "RESERVED"),
		attribute.String("inventory.reservation_id", resID),
	)
	middleware.WriteJSON(w, http.StatusOK, models.InventoryResponse{
		OrderID:       req.OrderID,
		Status:        "RESERVED",
		ReservationID: resID,
	})
}

func (s *InventoryServer) writeConflict(w http.ResponseWriter, ctx context.Context, sku string, start time.Time) {
	tc := logger.TraceContextFrom(ctx)
	span := trace.SpanFromContext(ctx)
	span.SetAttributes(attribute.String("inventory.sku", sku), attribute.String("inventory.status", "CONFLICT"))
	span.SetStatus(codes.Error, "inventory optimistic lock conflict")
	s.metrics.BusinessOperationsTotal.WithLabelValues("reserve_inventory", "conflict").Inc()
	s.metrics.BusinessOperationDuration.WithLabelValues("reserve_inventory").Observe(time.Since(start).Seconds())
	s.metrics.ApplicationErrorsTotal.WithLabelValues("inventory_conflict").Inc()
	s.log.Error(ctx, "inventory optimistic lock conflict", map[string]any{
		"sku": sku,
	})
	middleware.WriteJSON(w, http.StatusConflict, models.ErrorResponse{
		Error:         "concurrent inventory conflict for SKU: " + sku,
		Code:          "INVENTORY_CONFLICT",
		CorrelationID: tc.CorrelationID,
		TraceID:       tc.TraceID,
	})
}

func (s *InventoryServer) handleRelease(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	ctx := r.Context()
	tc := logger.TraceContextFrom(ctx)

	var req models.ReleaseInventoryRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		s.metrics.ApplicationErrorsTotal.WithLabelValues("invalid_request").Inc()
		middleware.WriteJSON(w, http.StatusBadRequest, models.ErrorResponse{
			Error:         "invalid JSON request body",
			Code:          "INVALID_PAYLOAD",
			CorrelationID: tc.CorrelationID,
			TraceID:       tc.TraceID,
		})
		return
	}

	req.OrderID = strings.TrimSpace(req.OrderID)
	if req.OrderID == "" {
		middleware.WriteJSON(w, http.StatusBadRequest, models.ErrorResponse{
			Error:         "order_id is required",
			Code:          "VALIDATION_ERROR",
			CorrelationID: tc.CorrelationID,
			TraceID:       tc.TraceID,
		})
		return
	}
	ctx = logger.WithOrderID(ctx, req.OrderID)
	trace.SpanFromContext(ctx).SetAttributes(attribute.String("order.id", req.OrderID))

	s.mu.Lock()
	defer s.mu.Unlock()

	rec, exists := s.reservations[req.OrderID]
	if !exists || rec.Released {
		s.metrics.BusinessOperationsTotal.WithLabelValues("release_inventory", "noop").Inc()
		s.metrics.BusinessOperationDuration.WithLabelValues("release_inventory").Observe(time.Since(start).Seconds())
		s.log.Info(ctx, "inventory release noop (not reserved or already released)", map[string]any{
			"reason": req.Reason,
		})
		middleware.WriteJSON(w, http.StatusOK, models.InventoryResponse{
			OrderID: req.OrderID,
			Status:  "RELEASED",
			Message: "already released or not found",
		})
		return
	}

	for _, item := range rec.Items {
		s.stock[item.SKU] += item.Quantity
	}
	rec.Released = true

	s.metrics.BusinessOperationsTotal.WithLabelValues("release_inventory", "success").Inc()
	s.metrics.BusinessOperationDuration.WithLabelValues("release_inventory").Observe(time.Since(start).Seconds())
	s.log.Audit(ctx, "inventory reservation released", map[string]any{
		"reservation_id": rec.ReservationID,
		"reason":         req.Reason,
		"item_count":     len(rec.Items),
	})
	trace.SpanFromContext(ctx).SetAttributes(
		attribute.String("order.id", req.OrderID),
		attribute.String("inventory.status", "RELEASED"),
		attribute.String("inventory.reservation_id", rec.ReservationID),
		attribute.String("inventory.release_reason", req.Reason),
	)

	middleware.WriteJSON(w, http.StatusOK, models.InventoryResponse{
		OrderID:       req.OrderID,
		Status:        "RELEASED",
		ReservationID: rec.ReservationID,
	})
}

func (s *InventoryServer) saveReservationLocked(orderID string, rec *reservationRecord) {
	if _, exists := s.reservations[orderID]; !exists {
		if len(s.reservationOrder) >= s.maxReservations {
			evictID := s.reservationOrder[0]
			s.reservationOrder = s.reservationOrder[1:]
			delete(s.reservations, evictID)
		}
		s.reservationOrder = append(s.reservationOrder, orderID)
	}
	s.reservations[orderID] = rec
}
