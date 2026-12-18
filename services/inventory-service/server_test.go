package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/clm-platform/clm/internal/logger"
	"github.com/clm-platform/clm/internal/models"
	"github.com/clm-platform/clm/internal/telemetry"
)

func TestInventoryReserveReleaseAndConflict(t *testing.T) {
	var logBuf bytes.Buffer
	log := logger.New(logger.Options{ServiceName: "inventory-service", Level: "INFO", Output: &logBuf})
	srv := NewInventoryServer(InventoryConfig{ConflictRate: 0}, log, telemetry.NewRegistry())
	h := srv.Handler()

	// Reserve SKU-LOW-STOCK (initial stock = 2)
	body, _ := json.Marshal(models.ReserveInventoryRequest{
		OrderID: "ord-1",
		Items:   []models.OrderItem{{SKU: "SKU-LOW-STOCK", Quantity: 2}},
	})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/inventory/reserve", bytes.NewReader(body)))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}

	// Second order fails insufficient stock
	body2, _ := json.Marshal(models.ReserveInventoryRequest{
		OrderID: "ord-2",
		Items:   []models.OrderItem{{SKU: "SKU-LOW-STOCK", Quantity: 1}},
	})
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, httptest.NewRequest(http.MethodPost, "/api/v1/inventory/reserve", bytes.NewReader(body2)))
	if rec2.Code != http.StatusConflict {
		t.Fatalf("expected 409 insufficient stock, got %d", rec2.Code)
	}

	// Release ord-1 restores stock
	relBody, _ := json.Marshal(models.ReleaseInventoryRequest{OrderID: "ord-1", Reason: "payment_failed"})
	rec3 := httptest.NewRecorder()
	h.ServeHTTP(rec3, httptest.NewRequest(http.MethodPost, "/api/v1/inventory/release", bytes.NewReader(relBody)))
	if rec3.Code != http.StatusOK {
		t.Fatalf("expected 200 release, got %d", rec3.Code)
	}

	// Now ord-2 succeeds
	rec4 := httptest.NewRecorder()
	h.ServeHTTP(rec4, httptest.NewRequest(http.MethodPost, "/api/v1/inventory/reserve", bytes.NewReader(body2)))
	if rec4.Code != http.StatusOK {
		t.Fatalf("expected 200 after release, got %d: %s", rec4.Code, rec4.Body.String())
	}

	// Deterministic SKU-CONFLICT returns 409
	conflictBody, _ := json.Marshal(models.ReserveInventoryRequest{
		OrderID: "ord-3",
		Items:   []models.OrderItem{{SKU: "SKU-CONFLICT", Quantity: 1}},
	})
	rec5 := httptest.NewRecorder()
	h.ServeHTTP(rec5, httptest.NewRequest(http.MethodPost, "/api/v1/inventory/reserve", bytes.NewReader(conflictBody)))
	if rec5.Code != http.StatusConflict {
		t.Fatalf("expected 409 on SKU-CONFLICT, got %d", rec5.Code)
	}
}
