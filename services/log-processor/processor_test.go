package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/clm-platform/clm/internal/logger"
	"github.com/clm-platform/clm/internal/messaging"
	"github.com/clm-platform/clm/internal/models"
	"github.com/clm-platform/clm/internal/telemetry"
)

type mockDelivery struct {
	body        []byte
	routingKey  string
	headers     map[string]any
	redelivered bool
	acked       atomic.Bool
	nacked      atomic.Bool
	requeued    atomic.Bool
}

func (m *mockDelivery) Body() []byte            { return m.body }
func (m *mockDelivery) RoutingKey() string      { return m.routingKey }
func (m *mockDelivery) Headers() map[string]any { return m.headers }
func (m *mockDelivery) Redelivered() bool       { return m.redelivered }
func (m *mockDelivery) Ack(bool) error {
	m.acked.Store(true)
	return nil
}
func (m *mockDelivery) Nack(_ bool, requeue bool) error {
	m.nacked.Store(true)
	m.requeued.Store(requeue)
	return nil
}

type mockRepo struct {
	mu       sync.Mutex
	stored   map[string]models.LogEvent
	failNext int
	pingErr  error
	failErr  error
}

func newMockRepo() *mockRepo {
	return &mockRepo{stored: make(map[string]models.LogEvent)}
}

func (r *mockRepo) InsertBatch(_ context.Context, events []models.LogEvent) (int, int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.failNext > 0 {
		r.failNext--
		if r.failNext == 0 {
			r.pingErr = nil
		}
		if r.failErr != nil {
			return 0, 0, r.failErr
		}
		return 0, 0, errors.New("postgres connection refused")
	}
	if r.failErr != nil {
		return 0, 0, r.failErr
	}
	inserted, dup := 0, 0
	for _, ev := range events {
		if _, exists := r.stored[ev.EventID]; exists {
			dup++
			continue
		}
		r.stored[ev.EventID] = ev
		inserted++
	}
	return inserted, dup, nil
}

func (r *mockRepo) Ping(_ context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.pingErr
}

func (r *mockRepo) PurgeExpired(_ context.Context, _, _ int) (int, error) { return 0, nil }
func (r *mockRepo) Close()                                                {}

type mockRetryPub struct {
	mu   sync.Mutex
	msgs []messaging.OutboundMessage
}

func (m *mockRetryPub) PublishBatch(_ context.Context, msgs []messaging.OutboundMessage) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.msgs = append(m.msgs, msgs...)
	return nil
}
func (m *mockRetryPub) Ready(_ context.Context) error { return nil }
func (m *mockRetryPub) Close() error                  { return nil }

func makeLogJSON(t *testing.T, ev models.LogEvent) []byte {
	t.Helper()
	if err := ev.Normalize("test"); err != nil {
		t.Fatalf("normalize test event: %v", err)
	}
	b, err := json.Marshal(ev)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return b
}

func TestProcessorBatchPersistenceIdempotencyAndMalformedDLQ(t *testing.T) {
	repo := newMockRepo()
	retryPub := &mockRetryPub{}
	var logBuf bytes.Buffer
	log := logger.New(logger.Options{ServiceName: "log-processor", Level: "INFO", Output: &logBuf})
	metrics := telemetry.NewProcessorMetrics(telemetry.NewRegistry())

	proc := NewLogProcessor(ProcessorConfig{
		Environment:    "test",
		BatchSize:      2,
		FlushInterval:  50 * time.Millisecond,
		MaxRetries:     3,
		DBRetryInitial: 10 * time.Millisecond,
		DBRetryMax:     20 * time.Millisecond,
	}, "", repo, retryPub, log, metrics)

	evID := models.NewEventID()
	ev1 := makeLogJSON(t, models.LogEvent{EventID: evID, ServiceName: "order-service", Level: "INFO", Message: "order created"})
	evDup := makeLogJSON(t, models.LogEvent{EventID: evID, ServiceName: "order-service", Level: "INFO", Message: "order created"})

	dBad := &mockDelivery{body: []byte(`{bad json`), routingKey: models.RoutingKeyApplication}
	d1 := &mockDelivery{body: ev1, routingKey: models.RoutingKeyApplication}
	dDup := &mockDelivery{body: evDup, routingKey: models.RoutingKeyApplication, redelivered: true}

	ch := make(chan Delivery, 3)
	ch <- dBad
	ch <- d1
	ch <- dDup
	close(ch)

	_ = proc.processStream(context.Background(), messaging.QueueApplication, ch)

	if !dBad.nacked.Load() || dBad.requeued.Load() {
		t.Fatalf("expected malformed message to be Nacked with requeue=false for DLQ")
	}
	if !d1.acked.Load() || !dDup.acked.Load() {
		t.Fatalf("expected valid + duplicate messages to be Acked after DB commit")
	}
	if len(repo.stored) != 1 {
		t.Fatalf("expected idempotent persistence of 1 unique record, got %d", len(repo.stored))
	}
}

func TestProcessorHoldsUnackedDuringDBOutageAndRecovers(t *testing.T) {
	repo := newMockRepo()
	repo.failNext = 2
	repo.pingErr = errors.New("db down")

	var logBuf bytes.Buffer
	log := logger.New(logger.Options{ServiceName: "log-processor", Level: "INFO", Output: &logBuf})
	proc := NewLogProcessor(ProcessorConfig{
		Environment:    "test",
		BatchSize:      1,
		FlushInterval:  20 * time.Millisecond,
		DBRetryInitial: 15 * time.Millisecond,
		DBRetryMax:     30 * time.Millisecond,
	}, "", repo, &mockRetryPub{}, log, telemetry.NewProcessorMetrics(telemetry.NewRegistry()))

	d := &mockDelivery{
		body:       makeLogJSON(t, models.LogEvent{ServiceName: "payment-service", Level: "ERROR", Message: "timeout"}),
		routingKey: models.RoutingKeyError,
	}
	ch := make(chan Delivery, 1)
	ch <- d
	close(ch)

	_ = proc.processStream(context.Background(), messaging.QueueError, ch)

	if !d.acked.Load() {
		t.Fatalf("expected message to be Acked once Postgres recovered")
	}
	if len(repo.stored) != 1 {
		t.Fatalf("expected 1 persisted record after recovery, got %d", len(repo.stored))
	}
}

func TestProcessorBoundedRetriesThenDLQ(t *testing.T) {
	repo := newMockRepo()
	repo.failErr = errors.New("unexpected serialization error")
	// Ping returns nil -> DB reachable, isolated per-record retry/DLQ path.
	retryPub := &mockRetryPub{}
	var logBuf bytes.Buffer
	log := logger.New(logger.Options{ServiceName: "log-processor", Level: "INFO", Output: &logBuf})
	proc := NewLogProcessor(ProcessorConfig{
		Environment:   "test",
		BatchSize:     1,
		FlushInterval: 20 * time.Millisecond,
		MaxRetries:    2,
	}, "", repo, retryPub, log, telemetry.NewProcessorMetrics(telemetry.NewRegistry()))

	// First attempt (retry_count=0 < 2) -> retry exchange
	dRetry := &mockDelivery{
		body:       makeLogJSON(t, models.LogEvent{ServiceName: "order-service", Level: "INFO", Message: "transient"}),
		routingKey: models.RoutingKeyApplication,
		headers:    map[string]any{},
	}
	// Exhausted attempt (retry_count=2 >= 2) -> DLX
	dExhausted := &mockDelivery{
		body:       makeLogJSON(t, models.LogEvent{ServiceName: "order-service", Level: "INFO", Message: "exhausted"}),
		routingKey: models.RoutingKeyApplication,
		headers:    map[string]any{messaging.HeaderRetryCount: int32(2)},
	}

	ch := make(chan Delivery, 2)
	ch <- dRetry
	ch <- dExhausted
	close(ch)

	_ = proc.processStream(context.Background(), messaging.QueueApplication, ch)

	if !dRetry.acked.Load() || !dExhausted.acked.Load() {
		t.Fatalf("expected originals to be Acked after publishing to retry/DLX")
	}
	if len(retryPub.msgs) != 2 {
		t.Fatalf("expected 2 outbound retry/DLQ publishes, got %d", len(retryPub.msgs))
	}
	if retryPub.msgs[0].Exchange != messaging.ExchangeRetry || retryPub.msgs[0].RoutingKey != models.RoutingKeyApplication {
		t.Fatalf("expected first message to retry exchange, got %+v", retryPub.msgs[0])
	}
	if retryPub.msgs[1].Exchange != messaging.ExchangeDLX || retryPub.msgs[1].RoutingKey != messaging.RoutingKeyDLQ {
		t.Fatalf("expected second message to DLX, got %+v", retryPub.msgs[1])
	}
}

func TestProcessorSimulatedCrashBeforeAckPreventsDuplicates(t *testing.T) {
	repo := newMockRepo()
	var logBuf bytes.Buffer
	log := logger.New(logger.Options{ServiceName: "log-processor", Level: "INFO", Output: &logBuf})
	proc := NewLogProcessor(ProcessorConfig{
		Environment:          "test",
		BatchSize:            1,
		FlushInterval:        20 * time.Millisecond,
		EnableFaultInjection: true,
	}, "", repo, &mockRetryPub{}, log, telemetry.NewProcessorMetrics(telemetry.NewRegistry()))

	evID := models.NewEventID()
	raw := makeLogJSON(t, models.LogEvent{
		EventID:     evID,
		ServiceName: "order-service",
		Level:       "INFO",
		Message:     "crash-before-ack test",
		Metadata:    map[string]any{"__clm_fault_crash_before_ack": true},
	})

	// Attempt 1: commits to DB, then crashes before Ack.
	d1 := &mockDelivery{body: raw, routingKey: models.RoutingKeyApplication}
	ch1 := make(chan Delivery, 1)
	ch1 <- d1
	close(ch1)
	err := proc.processStream(context.Background(), messaging.QueueApplication, ch1)
	if !errors.Is(err, errSimulatedCrashBeforeAck) {
		t.Fatalf("expected simulated crash error, got %v", err)
	}
	if d1.acked.Load() {
		t.Fatalf("delivery 1 must NOT be acked on simulated crash")
	}
	if len(repo.stored) != 1 {
		t.Fatalf("expected record already committed to DB, got %d", len(repo.stored))
	}

	// Attempt 2: RabbitMQ redelivers same event -> idempotent upsert, Ack succeeds, still 1 DB row.
	d2 := &mockDelivery{body: raw, routingKey: models.RoutingKeyApplication, redelivered: true}
	ch2 := make(chan Delivery, 1)
	ch2 <- d2
	close(ch2)
	_ = proc.processStream(context.Background(), messaging.QueueApplication, ch2)

	if !d2.acked.Load() {
		t.Fatalf("redelivered message should be acked")
	}
	if len(repo.stored) != 1 {
		t.Fatalf("expected NO duplicate row in DB, got %d", len(repo.stored))
	}
}
