//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/clm-platform/clm/internal/messaging"
	"github.com/clm-platform/clm/internal/models"
)

type envConfig struct {
	orderURL   string
	gatewayURL string
	promURL    string
	tempoURL   string
	pgDSN      string
	amqpAdmin  string
}

func loadEnv(t *testing.T) envConfig {
	t.Helper()
	get := func(k, def string) string {
		if v := strings.TrimSpace(os.Getenv(k)); v != "" {
			return v
		}
		return def
	}
	pgUser := get("POSTGRES_USER", "clm_admin")
	pgPass := get("POSTGRES_PASSWORD", "change_me_pg_admin_2026")
	pgDB := get("POSTGRES_DB", "clm_logs_db")
	pgURL := &url.URL{
		Scheme:   "postgres",
		User:     url.UserPassword(pgUser, pgPass),
		Host:     get("TEST_POSTGRES_HOST", "127.0.0.1:5432"),
		Path:     "/" + pgDB,
		RawQuery: "sslmode=disable",
	}

	rmqHost := get("TEST_RABBITMQ_HOST", "127.0.0.1")
	rmqPort := get("TEST_RABBITMQ_PORT", "5672")
	rmqUser := get("RABBITMQ_ADMIN_USER", "clm_admin")
	rmqPass := get("RABBITMQ_ADMIN_PASSWORD", "change_me_admin_pass_2026")
	rmqVhost := get("RABBITMQ_VHOST", "clm")

	return envConfig{
		orderURL:   get("TEST_ORDER_URL", "http://127.0.0.1:8081"),
		gatewayURL: get("TEST_GATEWAY_URL", "http://127.0.0.1:8084"),
		promURL:    get("TEST_PROMETHEUS_URL", "http://127.0.0.1:9090"),
		tempoURL:   get("TEST_TEMPO_URL", "http://127.0.0.1:3200"),
		pgDSN:      pgURL.String(),
		amqpAdmin:  messaging.BuildAMQPURL(rmqHost, rmqPort, rmqUser, rmqPass, rmqVhost),
	}
}

func openPG(t *testing.T, dsn string) *pgxpool.Pool {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("connect postgres: %v", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		t.Fatalf("ping postgres (ensure stack started with `make up-debug`): %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(300 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for: %s", timeout, desc)
}

func TestIntegrationOrderMicroservicesAndPipelineE2E(t *testing.T) {
	cfg := loadEnv(t)
	pool := openPG(t, cfg.pgDSN)
	client := &http.Client{Timeout: 10 * time.Second}

	corrID := "it-e2e-" + uuid.NewString()[:8]
	reqBody, _ := json.Marshal(models.CreateOrderRequest{
		CustomerID:             "it-cust-1",
		Items:                  []models.OrderItem{{SKU: "SKU-MILK-1L", Quantity: 1}},
		AmountCents:            3200,
		Currency:               "IDR",
		SimulatePaymentFailure: true, // Deterministic across all 3 services + saga release
	})
	req, _ := http.NewRequest(http.MethodPost, cfg.orderURL+"/api/v1/orders", bytes.NewReader(reqBody))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Correlation-ID", corrID)

	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("POST /api/v1/orders failed: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)

	if resp.StatusCode != http.StatusPaymentRequired && resp.StatusCode != http.StatusGatewayTimeout && resp.StatusCode != http.StatusConflict {
		t.Fatalf("unexpected status %d: %s", resp.StatusCode, string(body))
	}

	var order models.Order
	if err := json.Unmarshal(body, &order); err != nil || order.OrderID == "" {
		t.Fatalf("invalid order response: %v body=%s", err, string(body))
	}

	// Verify GET /api/v1/orders/{id}
	getResp, err := client.Get(cfg.orderURL + "/api/v1/orders/" + order.OrderID)
	if err != nil {
		t.Fatalf("GET order failed: %v", err)
	}
	getResp.Body.Close()
	if getResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on GET order, got %d", getResp.StatusCode)
	}

	// Wait for stdout -> Docker -> Fluent Bit -> Gateway -> RabbitMQ -> Processor -> Postgres
	waitUntil(t, 20*time.Second, "logs from all 3 services persisted in PostgreSQL for "+corrID, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		var distinctServices int
		err := pool.QueryRow(ctx,
			"SELECT count(DISTINCT service_name) FROM clm_logs WHERE correlation_id = $1 AND container_id IS NOT NULL AND container_id <> ''",
			corrID,
		).Scan(&distinctServices)
		return err == nil && distinctServices >= 3
	})
}

func TestIntegrationGatewayPublishConfirmAndIdempotency(t *testing.T) {
	cfg := loadEnv(t)
	pool := openPG(t, cfg.pgDSN)
	client := &http.Client{Timeout: 5 * time.Second}

	fixedEventID := models.NewEventID()
	ts := time.Now().UTC().Truncate(time.Millisecond)
	ev := models.LogEvent{
		EventID:       fixedEventID,
		Timestamp:     ts,
		ServiceName:   "integration-test",
		Environment:   "local",
		Level:         models.LevelInfo,
		Category:      models.CategoryAudit,
		Message:       "idempotency verification event",
		CorrelationID: "it-idem-" + fixedEventID[:8],
		Metadata:      map[string]any{"attempt": "duplicate_test"},
	}
	payload, _ := json.Marshal(ev)

	// Send exact same event_id 3 times through Gateway -> RabbitMQ -> Processor -> Postgres
	for i := range 3 {
		resp, err := client.Post(cfg.gatewayURL+"/api/v1/logs", "application/json", bytes.NewReader(payload))
		if err != nil {
			t.Fatalf("attempt %d POST /api/v1/logs failed: %v", i+1, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("attempt %d expected 200, got %d", i+1, resp.StatusCode)
		}
	}

	waitUntil(t, 15*time.Second, "event persisted in clm_logs", func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		var count int
		_ = pool.QueryRow(ctx, "SELECT count(*) FROM clm_logs WHERE event_id = $1", fixedEventID).Scan(&count)
		return count == 1
	})

	// Give extra time for any duplicate deliveries to flush and verify row count stays strictly 1
	time.Sleep(1500 * time.Millisecond)
	var finalCount int
	var storedTS time.Time
	err := pool.QueryRow(context.Background(),
		"SELECT count(*), min(timestamp) FROM clm_logs WHERE event_id = $1", fixedEventID,
	).Scan(&finalCount, &storedTS)
	if err != nil {
		t.Fatalf("query idempotency row: %v", err)
	}
	if finalCount != 1 {
		t.Fatalf("expected strictly 1 row for duplicate event_id %s, got %d", fixedEventID, finalCount)
	}
	if !storedTS.UTC().Equal(ts) {
		t.Fatalf("timestamp not preserved: expected %v, got %v", ts, storedTS.UTC())
	}

	// Verify malformed JSON gets 400 Bad Request from Gateway
	badResp, err := client.Post(cfg.gatewayURL+"/api/v1/logs", "application/json", strings.NewReader("{bad"))
	if err != nil {
		t.Fatalf("POST malformed json failed: %v", err)
	}
	badResp.Body.Close()
	if badResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for malformed payload, got %d", badResp.StatusCode)
	}
}

func TestIntegrationMalformedMessageRoutedToDLQAndRetryQueueWorks(t *testing.T) {
	cfg := loadEnv(t)
	pool := openPG(t, cfg.pgDSN)

	conn, err := amqp.Dial(cfg.amqpAdmin)
	if err != nil {
		t.Fatalf("dial rabbitmq: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("open channel: %v", err)
	}
	defer ch.Close()

	// Drain any prior DLQ messages first so our assertion is exact
	_, _ = ch.QueuePurge(messaging.QueueDLQ, false)

	// 1. Publish a poison (non-JSON) message directly to clm.logs.exchange -> clm.logs.queue
	poisonMarker := "poison-" + uuid.NewString()
	err = ch.PublishWithContext(context.Background(), messaging.ExchangeLogs, models.RoutingKeyApplication, false, false, amqp.Publishing{
		DeliveryMode: amqp.Persistent,
		ContentType:  "application/json",
		MessageId:    poisonMarker,
		Body:         []byte(`{"broken": ` + poisonMarker),
	})
	if err != nil {
		t.Fatalf("publish poison message: %v", err)
	}

	// Processor should immediately Nack(requeue=false) -> clm.logs.dlx -> clm.logs.dlq
	waitUntil(t, 10*time.Second, "poison message appears in clm.logs.dlq", func() bool {
		msg, ok, err := ch.Get(messaging.QueueDLQ, true)
		if err != nil || !ok {
			return false
		}
		return msg.MessageId == poisonMarker || strings.Contains(string(msg.Body), poisonMarker)
	})

	// 2. Verify delayed retry queue TTL -> dead-letters back to clm.logs.exchange -> persisted in Postgres
	retryEventID := models.NewEventID()
	retryEvent := models.LogEvent{
		EventID:     retryEventID,
		Timestamp:   time.Now().UTC(),
		ServiceName: "integration-retry-test",
		Environment: "local",
		Level:       models.LevelError,
		Category:    models.CategoryError,
		Message:     "delayed retry topology verification",
	}
	retryBody, _ := json.Marshal(retryEvent)

	err = ch.PublishWithContext(context.Background(), messaging.ExchangeRetry, models.RoutingKeyError, false, false, amqp.Publishing{
		DeliveryMode: amqp.Persistent,
		ContentType:  "application/json",
		MessageId:    retryEventID,
		Headers:      amqp.Table{messaging.HeaderRetryCount: int32(1)},
		Body:         retryBody,
	})
	if err != nil {
		t.Fatalf("publish to retry exchange: %v", err)
	}

	// Retry queue TTL is 10s by default; allow up to 20s for TTL expiry + consumption + DB insert
	waitUntil(t, 20*time.Second, "retry-queued error event persisted in PostgreSQL after TTL expiry", func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		var count int
		_ = pool.QueryRow(ctx, "SELECT count(*) FROM clm_logs WHERE event_id = $1", retryEventID).Scan(&count)
		return count == 1
	})
}

func TestIntegrationPrometheusTargetsHealthy(t *testing.T) {
	cfg := loadEnv(t)
	resp, err := http.Get(cfg.promURL + "/api/v1/targets")
	if err != nil {
		t.Fatalf("query prometheus targets: %v", err)
	}
	defer resp.Body.Close()

	var parsed struct {
		Status string `json:"status"`
		Data   struct {
			ActiveTargets []struct {
				Labels map[string]string `json:"labels"`
				Health string            `json:"health"`
			} `json:"activeTargets"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		t.Fatalf("decode prometheus targets: %v", err)
	}
	if parsed.Status != "success" || len(parsed.Data.ActiveTargets) < 9 {
		t.Fatalf("expected >=9 active targets, got %d (status=%s)", len(parsed.Data.ActiveTargets), parsed.Status)
	}
	for _, target := range parsed.Data.ActiveTargets {
		if target.Health != "up" {
			t.Errorf("prometheus target %s is not up (health=%s)", target.Labels["job"], target.Health)
		}
	}
	fmt.Printf("Verified %d Prometheus targets healthy\n", len(parsed.Data.ActiveTargets))
}

func TestIntegrationTempoTraceLogsAndExemplarCorrelation(t *testing.T) {
	cfg := loadEnv(t)
	pool := openPG(t, cfg.pgDSN)
	client := &http.Client{Timeout: 10 * time.Second}

	corrID := "it-3pillar-" + uuid.NewString()[:8]
	reqBody, _ := json.Marshal(models.CreateOrderRequest{
		CustomerID:             "it-rca-cust",
		Items:                  []models.OrderItem{{SKU: "SKU-MILK-1L", Quantity: 1}},
		AmountCents:            4100,
		Currency:               "IDR",
		SimulatePaymentFailure: true,
	})
	req, _ := http.NewRequest(http.MethodPost, cfg.orderURL+"/api/v1/orders", bytes.NewReader(reqBody))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Correlation-ID", corrID)

	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("POST /api/v1/orders: %v", err)
	}
	defer resp.Body.Close()

	var order models.Order
	if err := json.NewDecoder(resp.Body).Decode(&order); err != nil || order.TraceID == "" {
		t.Fatalf("expected valid order with trace_id, got %+v err=%v", order, err)
	}

	// 1. Verify distributed trace with spans from all 3 services arrives in Grafana Tempo.
	waitUntil(t, 20*time.Second, "Tempo trace with >= 5 spans for "+order.TraceID, func() bool {
		tResp, err := client.Get(cfg.tempoURL + "/api/traces/" + order.TraceID)
		if err != nil {
			return false
		}
		defer tResp.Body.Close()
		if tResp.StatusCode != http.StatusOK {
			return false
		}
		var traceResp struct {
			Batches []struct {
				ScopeSpans []struct {
					Spans []struct {
						Name string `json:"name"`
					} `json:"spans"`
				} `json:"scopeSpans"`
			} `json:"batches"`
		}
		if err := json.NewDecoder(tResp.Body).Decode(&traceResp); err != nil {
			return false
		}
		totalSpans := 0
		for _, b := range traceResp.Batches {
			for _, ss := range b.ScopeSpans {
				totalSpans += len(ss.Spans)
			}
		}
		return totalSpans >= 5
	})

	// 2. Verify PostgreSQL centralized logs share the exact same OTel trace_id across 3 services.
	waitUntil(t, 20*time.Second, "PostgreSQL logs correlated by trace_id "+order.TraceID, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		var distinctServices int
		err := pool.QueryRow(ctx,
			"SELECT count(DISTINCT service_name) FROM clm_logs WHERE trace_id = $1",
			order.TraceID,
		).Scan(&distinctServices)
		return err == nil && distinctServices >= 3
	})

	// 3. Verify Prometheus exemplar storage holds trace_id exemplars for order-service.
	waitUntil(t, 15*time.Second, "Prometheus exemplar containing trace_id", func() bool {
		q := url.Values{"query": {`http_request_duration_seconds_bucket{service="order-service"}`}}
		eResp, err := client.Get(cfg.promURL + "/api/v1/query_exemplars?" + q.Encode())
		if err != nil {
			return false
		}
		defer eResp.Body.Close()
		raw, _ := io.ReadAll(eResp.Body)
		return strings.Contains(string(raw), `"trace_id"`)
	})
}
