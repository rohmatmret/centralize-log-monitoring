package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/clm-platform/clm/internal/logger"
	"github.com/clm-platform/clm/internal/messaging"
	"github.com/clm-platform/clm/internal/models"
	"github.com/clm-platform/clm/internal/telemetry"
)

type fakePublisher struct {
	mu        sync.Mutex
	published []messaging.OutboundMessage
	err       error
	blockCh   chan struct{}
}

func (f *fakePublisher) PublishBatch(ctx context.Context, msgs []messaging.OutboundMessage) error {
	if f.blockCh != nil {
		select {
		case <-f.blockCh:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return f.err
	}
	f.published = append(f.published, msgs...)
	return nil
}

func (f *fakePublisher) Ready(_ context.Context) error { return f.err }
func (f *fakePublisher) Close() error                  { return nil }

func TestGatewayIngestBatchAndRouting(t *testing.T) {
	pub := &fakePublisher{}
	var logBuf bytes.Buffer
	log := logger.New(logger.Options{ServiceName: "log-ingestion-gateway", Level: "INFO", Output: &logBuf})
	srv := NewGatewayServer(GatewayConfig{
		Environment:       "test",
		MaxBodyBytes:      1 << 20,
		MaxInFlight:       4,
		PublishTimeout:    2 * time.Second,
		PublishMaxRetries: 2,
	}, pub, log, telemetry.NewRegistry())
	h := srv.Handler()

	// Simulates Fluent Bit enriched JSON batch (one app, one error, one audit without event_id).
	payload := `[
		{"timestamp":"2026-12-18T03:15:22.123Z","service_name":"order-service","level":"INFO","message":"order received","container_id":"abc123","stream":"stdout"},
		{"time":"2026-12-18T03:15:22.456Z","container_service":"payment-service","level":"ERROR","message":"gateway timeout","trace_id":"t1"},
		{"timestamp":"2026-12-18T03:15:22.789Z","service_name":"order-service","level":"INFO","category":"audit","message":"order confirmed","order_id":"ord-1"}
	]`

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/logs", strings.NewReader(payload)))

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if len(pub.published) != 3 {
		t.Fatalf("expected 3 published messages, got %d", len(pub.published))
	}
	if pub.published[0].RoutingKey != models.RoutingKeyApplication ||
		pub.published[1].RoutingKey != models.RoutingKeyError ||
		pub.published[2].RoutingKey != models.RoutingKeyAudit {
		t.Fatalf("unexpected routing keys: %s, %s, %s",
			pub.published[0].RoutingKey, pub.published[1].RoutingKey, pub.published[2].RoutingKey)
	}

	var decoded models.LogEvent
	if err := json.Unmarshal(pub.published[1].Body, &decoded); err != nil {
		t.Fatalf("unmarshal published event: %v", err)
	}
	if decoded.ServiceName != "payment-service" || decoded.EventID == "" {
		t.Fatalf("expected normalized service_name and generated event_id: %+v", decoded)
	}
	if decoded.Timestamp.Format(time.RFC3339Nano) != "2026-12-18T03:15:22.456Z" {
		t.Fatalf("timestamp not preserved: %v", decoded.Timestamp)
	}
}

func TestGatewayReturns503WhenBrokerUnavailable(t *testing.T) {
	pub := &fakePublisher{err: errors.New("rabbitmq down")}
	var logBuf bytes.Buffer
	log := logger.New(logger.Options{ServiceName: "log-ingestion-gateway", Level: "INFO", Output: &logBuf})
	srv := NewGatewayServer(GatewayConfig{
		Environment:       "test",
		MaxInFlight:       4,
		PublishTimeout:    500 * time.Millisecond,
		PublishMaxRetries: 2,
	}, pub, log, telemetry.NewRegistry())

	rec := httptest.NewRecorder()
	body := `{"service_name":"order-service","level":"INFO","message":"must not be silently acked"}`
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/logs", strings.NewReader(body)))

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when RabbitMQ down, got %d: %s", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("Retry-After") == "" {
		t.Fatalf("expected Retry-After header on 503")
	}
}

func TestGatewayPayloadLimitsAndBackpressure(t *testing.T) {
	blockCh := make(chan struct{})
	pub := &fakePublisher{blockCh: blockCh}
	var logBuf bytes.Buffer
	log := logger.New(logger.Options{ServiceName: "log-ingestion-gateway", Level: "INFO", Output: &logBuf})
	srv := NewGatewayServer(GatewayConfig{
		Environment:       "test",
		MaxBodyBytes:      128,
		MaxInFlight:       1,
		PublishTimeout:    2 * time.Second,
		PublishMaxRetries: 1,
	}, pub, log, telemetry.NewRegistry())
	h := srv.Handler()

	// Oversized request -> 413
	huge := `{"service_name":"order-service","level":"INFO","message":"` + strings.Repeat("x", 300) + `"}`
	recLarge := httptest.NewRecorder()
	h.ServeHTTP(recLarge, httptest.NewRequest(http.MethodPost, "/api/v1/logs", strings.NewReader(huge)))
	if recLarge.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 for oversized payload, got %d", recLarge.Code)
	}

	// Malformed JSON -> 400
	recBad := httptest.NewRecorder()
	h.ServeHTTP(recBad, httptest.NewRequest(http.MethodPost, "/api/v1/logs", strings.NewReader(`{not-json`)))
	if recBad.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for malformed json, got %d", recBad.Code)
	}

	// Backpressure: saturate MaxInFlight=1 and verify second request immediately gets 503.
	done := make(chan int, 1)
	go func() {
		rec1 := httptest.NewRecorder()
		h.ServeHTTP(rec1, httptest.NewRequest(http.MethodPost, "/api/v1/logs",
			strings.NewReader(`{"service_name":"order-service","level":"INFO","message":"first"}`)))
		done <- rec1.Code
	}()

	// Wait briefly for first request to acquire semaphore
	time.Sleep(30 * time.Millisecond)

	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, httptest.NewRequest(http.MethodPost, "/api/v1/logs",
		strings.NewReader(`{"service_name":"order-service","level":"INFO","message":"second"}`)))
	if rec2.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 under backpressure, got %d", rec2.Code)
	}

	close(blockCh)
	if code := <-done; code != http.StatusOK {
		t.Fatalf("expected first request to succeed with 200, got %d", code)
	}
}
