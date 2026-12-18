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

func TestPaymentAuthorizeOutcomes(t *testing.T) {
	var logBuf bytes.Buffer
	log := logger.New(logger.Options{ServiceName: "payment-service", Level: "INFO", Output: &logBuf})
	srv := NewPaymentServer(PaymentConfig{
		MinLatencyMs:   1,
		MaxLatencyMs:   2,
		FailureRate:    0,
		TimeoutRate:    0,
		TimeoutDelayMs: 10,
	}, log, telemetry.NewRegistry())
	h := srv.Handler()

	t.Run("success", func(t *testing.T) {
		body, _ := json.Marshal(models.PaymentRequest{
			OrderID:     "ord-100",
			CustomerID:  "cust-1",
			AmountCents: 2500,
			Currency:    "IDR",
		})
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/payments", bytes.NewReader(body)))
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
		}
		var resp models.PaymentResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil || resp.PaymentID == "" || resp.Status != "AUTHORIZED" {
			t.Fatalf("unexpected payment response: %+v err=%v", resp, err)
		}
	})

	t.Run("simulated decline", func(t *testing.T) {
		body, _ := json.Marshal(models.PaymentRequest{
			OrderID:         "ord-101",
			CustomerID:      "cust-1",
			AmountCents:     2500,
			SimulateFailure: true,
		})
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/payments", bytes.NewReader(body)))
		if rec.Code != http.StatusPaymentRequired {
			t.Fatalf("expected 402, got %d", rec.Code)
		}
	})

	t.Run("simulated gateway timeout", func(t *testing.T) {
		body, _ := json.Marshal(models.PaymentRequest{
			OrderID:         "ord-102",
			CustomerID:      "cust-1",
			AmountCents:     2500,
			SimulateTimeout: true,
		})
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/payments", bytes.NewReader(body)))
		if rec.Code != http.StatusGatewayTimeout {
			t.Fatalf("expected 504, got %d", rec.Code)
		}
	})
}
