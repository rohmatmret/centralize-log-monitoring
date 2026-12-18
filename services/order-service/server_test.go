package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/clm-platform/clm/internal/logger"
	"github.com/clm-platform/clm/internal/middleware"
	"github.com/clm-platform/clm/internal/models"
	"github.com/clm-platform/clm/internal/telemetry"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestOrderLifecycleAndSagaCompensation(t *testing.T) {
	var releaseCalled atomic.Int32
	var seenCorrID string

	invMux := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenCorrID = r.Header.Get(middleware.HeaderCorrelationID)
		switch r.URL.Path {
		case "/api/v1/inventory/reserve":
			var req models.ReserveInventoryRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			if len(req.Items) > 0 && req.Items[0].SKU == "SKU-OUT-OF-STOCK" {
				middleware.WriteJSON(w, http.StatusConflict, models.ErrorResponse{Error: "out of stock"})
				return
			}
			middleware.WriteJSON(w, http.StatusOK, models.InventoryResponse{OrderID: req.OrderID, Status: "RESERVED"})
		case "/api/v1/inventory/release":
			releaseCalled.Add(1)
			middleware.WriteJSON(w, http.StatusOK, models.InventoryResponse{Status: "RELEASED"})
		case "/health":
			w.WriteHeader(http.StatusOK)
		}
	})

	payMux := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		var req models.PaymentRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.SimulateFailure {
			middleware.WriteJSON(w, http.StatusPaymentRequired, models.PaymentResponse{
				OrderID: req.OrderID, Status: "DECLINED", FailureReason: "declined",
			})
			return
		}
		middleware.WriteJSON(w, http.StatusOK, models.PaymentResponse{
			PaymentID: "pay-abc", OrderID: req.OrderID, Status: "AUTHORIZED",
		})
	})

	var logBuf bytes.Buffer
	log := logger.New(logger.Options{ServiceName: "order-service", Level: "INFO", Output: &logBuf})
	srv := NewOrderServer(OrderConfig{
		InventoryBaseURL: "http://inventory.internal",
		PaymentBaseURL:   "http://payment.internal",
		HTTPTimeout:      2 * time.Second,
		MaxInMemory:      2, // test bounded eviction too
	}, log, telemetry.NewRegistry())

	srv.httpClient.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		rec := httptest.NewRecorder()
		switch r.URL.Host {
		case "inventory.internal":
			invMux.ServeHTTP(rec, r)
		case "payment.internal":
			payMux.ServeHTTP(rec, r)
		default:
			rec.WriteHeader(http.StatusNotFound)
		}
		return rec.Result(), nil
	})
	h := srv.Handler()

	// 1. Successful order creation + trace propagation + GET retrieval
	createBody, _ := json.Marshal(models.CreateOrderRequest{
		CustomerID:  "cust-1",
		Items:       []models.OrderItem{{SKU: "SKU-MILK-1L", Quantity: 1}},
		AmountCents: 2500,
	})
	req := httptest.NewRequest(http.MethodPost, "/api/v1/orders", bytes.NewReader(createBody))
	req.Header.Set(middleware.HeaderCorrelationID, "corr-e2e-1")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d: %s", rec.Code, rec.Body.String())
	}
	if seenCorrID != "corr-e2e-1" {
		t.Fatalf("expected correlation ID propagated to inventory, got %q", seenCorrID)
	}
	var created models.Order
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatalf("unmarshal order: %v", err)
	}
	if created.Status != models.OrderStatusConfirmed || created.PaymentID != "pay-abc" {
		t.Fatalf("unexpected confirmed order: %+v", created)
	}

	getRec := httptest.NewRecorder()
	h.ServeHTTP(getRec, httptest.NewRequest(http.MethodGet, "/api/v1/orders/"+created.OrderID, nil))
	if getRec.Code != http.StatusOK {
		t.Fatalf("expected 200 GET order, got %d", getRec.Code)
	}

	// 2. Payment failure triggers inventory release compensation
	failPayBody, _ := json.Marshal(models.CreateOrderRequest{
		CustomerID:             "cust-2",
		Items:                  []models.OrderItem{{SKU: "SKU-MILK-1L", Quantity: 1}},
		AmountCents:            5000,
		SimulatePaymentFailure: true,
	})
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, httptest.NewRequest(http.MethodPost, "/api/v1/orders", bytes.NewReader(failPayBody)))
	if rec2.Code != http.StatusPaymentRequired {
		t.Fatalf("expected 402 on payment failure, got %d", rec2.Code)
	}
	if releaseCalled.Load() != 1 {
		t.Fatalf("expected inventory release compensation to be called once, got %d", releaseCalled.Load())
	}

	// 3. Inventory conflict + bounded memory eviction (MaxInMemory=2 -> first order evicted)
	conflictBody, _ := json.Marshal(models.CreateOrderRequest{
		CustomerID:  "cust-3",
		Items:       []models.OrderItem{{SKU: "SKU-OUT-OF-STOCK", Quantity: 1}},
		AmountCents: 1000,
	})
	rec3 := httptest.NewRecorder()
	h.ServeHTTP(rec3, httptest.NewRequest(http.MethodPost, "/api/v1/orders", bytes.NewReader(conflictBody)))
	if rec3.Code != http.StatusConflict {
		t.Fatalf("expected 409 on inventory failure, got %d", rec3.Code)
	}

	evictedRec := httptest.NewRecorder()
	h.ServeHTTP(evictedRec, httptest.NewRequest(http.MethodGet, "/api/v1/orders/"+created.OrderID, nil))
	if evictedRec.Code != http.StatusNotFound {
		t.Fatalf("expected oldest order to be evicted (404), got %d", evictedRec.Code)
	}
}
