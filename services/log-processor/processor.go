package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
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

var errSimulatedCrashBeforeAck = errors.New("simulated crash after DB commit before AMQP ack")

// ProcessorConfig tunes concurrency, batching, retries, and retention.
type ProcessorConfig struct {
	Environment          string
	PrefetchCount        int
	BatchSize            int
	FlushInterval        time.Duration
	AppWorkers           int
	ErrorWorkers         int
	MaxRetries           int
	DBRetryInitial       time.Duration
	DBRetryMax           time.Duration
	RetentionDays        int
	RetentionInterval    time.Duration
	RetentionBatchSize   int
	EnableFaultInjection bool
}

// Delivery abstracts an AMQP delivery so batching, ack/nack, retry, and DLQ
// logic can be unit tested deterministically without a live broker.
type Delivery interface {
	Body() []byte
	RoutingKey() string
	Headers() map[string]any
	Redelivered() bool
	Ack(multiple bool) error
	Nack(multiple, requeue bool) error
}

type amqpDelivery struct {
	d amqp.Delivery
}

func (a amqpDelivery) Body() []byte            { return a.d.Body }
func (a amqpDelivery) RoutingKey() string      { return a.d.RoutingKey }
func (a amqpDelivery) Headers() map[string]any { return map[string]any(a.d.Headers) }
func (a amqpDelivery) Redelivered() bool       { return a.d.Redelivered }
func (a amqpDelivery) Ack(multiple bool) error { return a.d.Ack(multiple) }
func (a amqpDelivery) Nack(multiple, requeue bool) error {
	return a.d.Nack(multiple, requeue)
}

type pendingItem struct {
	delivery Delivery
	event    models.LogEvent
}

// LogProcessor consumes RabbitMQ log queues, batches records, persists them
// idempotently to PostgreSQL, and manages retries and dead-lettering.
type LogProcessor struct {
	cfg            ProcessorConfig
	amqpURL        string
	repo           LogRepository
	retryPublisher messaging.Publisher
	log            *logger.Logger
	metrics        *telemetry.ProcessorMetrics

	activeWorkers atomic.Int32
	faultFired    sync.Map // ensures simulated crash fires once per event_id so redelivery succeeds
}

func NewLogProcessor(
	cfg ProcessorConfig,
	amqpURL string,
	repo LogRepository,
	retryPublisher messaging.Publisher,
	log *logger.Logger,
	metrics *telemetry.ProcessorMetrics,
) *LogProcessor {
	if cfg.PrefetchCount <= 0 {
		cfg.PrefetchCount = 200
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 100
	}
	if cfg.FlushInterval <= 0 {
		cfg.FlushInterval = 500 * time.Millisecond
	}
	if cfg.AppWorkers <= 0 {
		cfg.AppWorkers = 2
	}
	if cfg.ErrorWorkers <= 0 {
		cfg.ErrorWorkers = 2
	}
	if cfg.MaxRetries <= 0 {
		cfg.MaxRetries = 5
	}
	if cfg.DBRetryInitial <= 0 {
		cfg.DBRetryInitial = 500 * time.Millisecond
	}
	if cfg.DBRetryMax <= 0 {
		cfg.DBRetryMax = 10 * time.Second
	}
	if cfg.Environment == "" {
		cfg.Environment = "local"
	}
	return &LogProcessor{
		cfg:            cfg,
		amqpURL:        amqpURL,
		repo:           repo,
		retryPublisher: retryPublisher,
		log:            log,
		metrics:        metrics,
	}
}

// Ready checks both PostgreSQL connectivity and active RabbitMQ consumption.
func (p *LogProcessor) Ready(ctx context.Context) error {
	if err := p.repo.Ping(ctx); err != nil {
		return fmt.Errorf("postgres unavailable: %w", err)
	}
	if p.activeWorkers.Load() <= 0 {
		return errors.New("no active rabbitmq consumer workers")
	}
	return nil
}

// Run starts all consumer worker pools and the periodic retention cleanup goroutine.
// It blocks until ctx is cancelled and all workers have exited cleanly.
func (p *LogProcessor) Run(ctx context.Context) {
	var wg sync.WaitGroup

	for i := range p.cfg.AppWorkers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			p.runWorkerLoop(ctx, messaging.QueueApplication, fmt.Sprintf("app-%d", id+1))
		}(i)
	}

	for i := range p.cfg.ErrorWorkers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			p.runWorkerLoop(ctx, messaging.QueueError, fmt.Sprintf("err-%d", id+1))
		}(i)
	}

	if p.cfg.RetentionDays > 0 && p.cfg.RetentionInterval > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p.runRetentionLoop(ctx)
		}()
	}

	wg.Wait()
}

func (p *LogProcessor) runWorkerLoop(ctx context.Context, queueName, workerName string) {
	backoff := 500 * time.Millisecond
	const maxBackoff = 5 * time.Second

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		err := p.consumeOnce(ctx, queueName, workerName)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			p.log.Warn(ctx, "rabbitmq consumer worker disconnected; reconnecting", map[string]any{
				"queue":  queueName,
				"worker": workerName,
				"error":  err.Error(),
			})
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
			backoff = min(backoff*2, maxBackoff)
		}
	}
}

func (p *LogProcessor) consumeOnce(ctx context.Context, queueName, workerName string) error {
	conn, err := amqp.DialConfig(p.amqpURL, amqp.Config{
		Heartbeat: 10 * time.Second,
		Dial:      amqp.DefaultDial(5 * time.Second),
	})
	if err != nil {
		return fmt.Errorf("dial rabbitmq: %w", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("open channel: %w", err)
	}
	defer ch.Close()

	if err := ch.Qos(p.cfg.PrefetchCount, 0, false); err != nil {
		return fmt.Errorf("set prefetch qos: %w", err)
	}

	deliveries, err := ch.Consume(
		queueName,
		"clm-processor-"+workerName,
		false, // manual acknowledgement ONLY after DB transaction commits
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		return fmt.Errorf("start consume on %s: %w", queueName, err)
	}

	p.activeWorkers.Add(1)
	defer p.activeWorkers.Add(-1)

	p.log.Info(ctx, "consumer worker subscribed", map[string]any{
		"queue":    queueName,
		"worker":   workerName,
		"prefetch": p.cfg.PrefetchCount,
		"batch":    p.cfg.BatchSize,
	})

	wrapped := make(chan Delivery, p.cfg.BatchSize)
	go func() {
		defer close(wrapped)
		for d := range deliveries {
			wrapped <- amqpDelivery{d: d}
		}
	}()

	return p.processStream(ctx, queueName, wrapped)
}

// processStream validates incoming deliveries, forms micro-batches, persists them,
// and acknowledges only after database commit succeeds.
func (p *LogProcessor) processStream(ctx context.Context, queueName string, deliveries <-chan Delivery) error {
	batch := make([]pendingItem, 0, p.cfg.BatchSize)
	ticker := time.NewTicker(p.cfg.FlushInterval)
	defer ticker.Stop()

	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		err := p.flushBatch(ctx, queueName, batch)
		batch = batch[:0]
		return err
	}

	for {
		select {
		case <-ctx.Done():
			// Best-effort flush of any already-buffered records before shutdown.
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = p.flushBatch(shutdownCtx, queueName, batch)
			cancel()
			return ctx.Err()

		case <-ticker.C:
			if err := flush(); err != nil {
				return err
			}

		case d, ok := <-deliveries:
			if !ok {
				if err := flush(); err != nil {
					return err
				}
				return errors.New("delivery channel closed")
			}

			p.metrics.MessagesConsumedTotal.WithLabelValues(queueName).Inc()

			ev, err := p.decodeAndValidate(d.Body())
			if err != nil {
				// Malformed/poison message: never retry indefinitely.
				// Nack(requeue=false) routes via queue x-dead-letter-exchange -> clm.logs.dlq.
				p.metrics.ProcessingErrorsTotal.WithLabelValues(queueName, "malformed").Inc()
				p.metrics.DLQPublishedTotal.WithLabelValues("malformed").Inc()
				p.log.Warn(ctx, "routing malformed message to dead-letter queue", map[string]any{
					"queue": queueName,
					"error": err.Error(),
				})
				_ = d.Nack(false, false)
				continue
			}

			batch = append(batch, pendingItem{delivery: d, event: ev})
			if len(batch) >= p.cfg.BatchSize {
				if err := flush(); err != nil {
					return err
				}
			}
		}
	}
}

func (p *LogProcessor) decodeAndValidate(body []byte) (models.LogEvent, error) {
	var ev models.LogEvent
	if err := json.Unmarshal(body, &ev); err != nil {
		return models.LogEvent{}, fmt.Errorf("invalid json: %w", err)
	}
	if err := ev.Normalize(p.cfg.Environment); err != nil {
		return models.LogEvent{}, fmt.Errorf("schema validation failed: %w", err)
	}
	return ev, nil
}

func (p *LogProcessor) flushBatch(ctx context.Context, queueName string, batch []pendingItem) error {
	if len(batch) == 0 {
		return nil
	}
	start := time.Now()
	ctx, span := otel.Tracer("log-processor").Start(
		ctx,
		"rabbitmq.process_batch",
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			attribute.String("messaging.system", "rabbitmq"),
			attribute.String("messaging.destination.name", queueName),
			attribute.Int("log.batch_size", len(batch)),
		),
	)
	defer span.End()

	events := make([]models.LogEvent, len(batch))
	for i, item := range batch {
		events[i] = item.event
	}

	dbCtx, dbSpan := otel.Tracer("log-processor").Start(
		ctx,
		"postgres.insert_batch",
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(
			attribute.String("peer.service", "postgres"),
			attribute.String("db.system", "postgresql"),
			attribute.String("db.operation", "INSERT"),
			attribute.Int("log.batch_size", len(events)),
		),
	)
	inserted, duplicates, err := p.repo.InsertBatch(dbCtx, events)
	if err == nil {
		dbSpan.SetAttributes(
			attribute.Int("log.inserted", inserted),
			attribute.Int("log.duplicates", duplicates),
		)
		dbSpan.End()
		return p.ackCommittedBatch(ctx, queueName, batch, inserted, duplicates, start)
	}
	dbSpan.RecordError(err)
	dbSpan.SetStatus(codes.Error, err.Error())
	dbSpan.End()
	span.RecordError(err)
	span.SetStatus(codes.Error, "postgres batch insert failed")

	p.metrics.PersistenceErrors.WithLabelValues("batch_insert_failed").Inc()
	p.metrics.ProcessingErrorsTotal.WithLabelValues(queueName, "db_error").Inc()
	p.log.Error(ctx, "failed to persist log batch to postgres", map[string]any{
		"queue":      queueName,
		"batch_size": len(batch),
		"error":      err.Error(),
	})

	// Case 1: PostgreSQL infrastructure outage (Scenario C).
	// Hold deliveries unacknowledged (creating prefetch backpressure) and retry with
	// exponential backoff until PostgreSQL recovers, rather than flooding DLQ or spin-requeuing.
	if pingErr := p.repo.Ping(ctx); pingErr != nil {
		backoff := p.cfg.DBRetryInitial
		for {
			select {
			case <-ctx.Done():
				// Leave messages unacked so RabbitMQ requeues them cleanly on channel close.
				return ctx.Err()
			case <-time.After(backoff):
			}

			inserted, duplicates, retryErr := p.repo.InsertBatch(ctx, events)
			if retryErr == nil {
				p.log.Info(ctx, "postgres recovered; persisted buffered unacked batch", map[string]any{
					"queue":      queueName,
					"batch_size": len(batch),
					"inserted":   inserted,
					"duplicates": duplicates,
				})
				return p.ackCommittedBatch(ctx, queueName, batch, inserted, duplicates, start)
			}

			p.metrics.PersistenceErrors.WithLabelValues("db_unavailable_retry").Inc()
			p.log.Warn(ctx, "postgres still unavailable; holding batch unacknowledged", map[string]any{
				"queue":      queueName,
				"batch_size": len(batch),
				"backoff_ms": backoff.Milliseconds(),
				"error":      retryErr.Error(),
			})
			backoff = min(backoff*2, p.cfg.DBRetryMax)
		}
	}

	// Case 2: PostgreSQL is reachable, so isolate per-record errors and apply bounded retries -> DLQ.
	for _, item := range batch {
		ins, dup, singleErr := p.repo.InsertBatch(ctx, []models.LogEvent{item.event})
		if singleErr == nil {
			_ = item.delivery.Ack(false)
			p.metrics.PersistenceSuccess.WithLabelValues(queueName).Add(float64(ins))
			if dup > 0 {
				p.metrics.DuplicatesSkippedTotal.Add(float64(dup))
			}
			continue
		}

		p.metrics.PersistenceErrors.WithLabelValues("record_insert_failed").Inc()
		p.handleRecordRetryOrDLQ(ctx, queueName, item, singleErr)
	}
	p.metrics.BatchSize.WithLabelValues(queueName).Observe(float64(len(batch)))
	middleware.ObserveWithTraceExemplar(ctx, p.metrics.ProcessingDuration.WithLabelValues(queueName), time.Since(start).Seconds())
	return nil
}

func (p *LogProcessor) ackCommittedBatch(
	ctx context.Context,
	queueName string,
	batch []pendingItem,
	inserted, duplicates int,
	start time.Time,
) error {
	// Optional Scenario F test hook (disabled by default):
	// Simulates a crash AFTER database commit succeeds but BEFORE RabbitMQ Ack is sent.
	if p.cfg.EnableFaultInjection {
		for _, item := range batch {
			if trigger, ok := item.event.Metadata["__clm_fault_crash_before_ack"].(bool); ok && trigger {
				if _, alreadyFired := p.faultFired.LoadOrStore(item.event.EventID, struct{}{}); !alreadyFired {
					p.log.Warn(ctx, "fault injection: simulating crash after DB commit before AMQP ack", map[string]any{
						"queue":    queueName,
						"event_id": item.event.EventID,
					})
					return errSimulatedCrashBeforeAck
				}
			}
		}
	}

	for _, item := range batch {
		if ackErr := item.delivery.Ack(false); ackErr != nil {
			p.metrics.ProcessingErrorsTotal.WithLabelValues(queueName, "ack_failed").Inc()
			p.log.Error(ctx, "failed to acknowledge committed message", map[string]any{
				"queue":    queueName,
				"event_id": item.event.EventID,
				"error":    ackErr.Error(),
			})
			return ackErr
		}
	}

	if inserted > 0 {
		p.metrics.PersistenceSuccess.WithLabelValues(queueName).Add(float64(inserted))
	}
	if duplicates > 0 {
		p.metrics.DuplicatesSkippedTotal.Add(float64(duplicates))
	}
	p.metrics.BatchSize.WithLabelValues(queueName).Observe(float64(len(batch)))
	middleware.ObserveWithTraceExemplar(ctx, p.metrics.ProcessingDuration.WithLabelValues(queueName), time.Since(start).Seconds())
	return nil
}

func (p *LogProcessor) handleRecordRetryOrDLQ(ctx context.Context, queueName string, item pendingItem, cause error) {
	retries := messaging.RetryCountFromHeaders(item.delivery.Headers())
	origRK := item.delivery.RoutingKey()
	if origRK == "" {
		origRK = item.event.RoutingKey()
	}

	if retries < p.cfg.MaxRetries && p.retryPublisher != nil {
		nextRetry := retries + 1
		msg := messaging.OutboundMessage{
			Exchange:   messaging.ExchangeRetry,
			RoutingKey: origRK,
			MessageID:  item.event.EventID,
			Timestamp:  item.event.Timestamp,
			Body:       item.delivery.Body(),
			Headers: amqp.Table{
				messaging.HeaderRetryCount:         int32(nextRetry),
				messaging.HeaderFailureReason:      cause.Error(),
				messaging.HeaderOriginalQueue:      queueName,
				messaging.HeaderOriginalRoutingKey: origRK,
			},
		}
		pubCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		if err := p.retryPublisher.PublishBatch(pubCtx, []messaging.OutboundMessage{msg}); err == nil {
			_ = item.delivery.Ack(false)
			p.metrics.RetriesScheduledTotal.WithLabelValues(queueName).Inc()
			p.log.Warn(ctx, "scheduled message for delayed retry", map[string]any{
				"queue":       queueName,
				"event_id":    item.event.EventID,
				"retry_count": nextRetry,
				"max_retries": p.cfg.MaxRetries,
				"error":       cause.Error(),
			})
			return
		}
		// Could not publish to retry queue; requeue briefly rather than silently drop.
		_ = item.delivery.Nack(false, true)
		return
	}

	// Retry budget exhausted -> route to DLQ with diagnostic headers.
	if p.retryPublisher != nil {
		msg := messaging.OutboundMessage{
			Exchange:   messaging.ExchangeDLX,
			RoutingKey: messaging.RoutingKeyDLQ,
			MessageID:  item.event.EventID,
			Timestamp:  item.event.Timestamp,
			Body:       item.delivery.Body(),
			Headers: amqp.Table{
				messaging.HeaderRetryCount:         int32(retries),
				messaging.HeaderFailureReason:      cause.Error(),
				messaging.HeaderOriginalQueue:      queueName,
				messaging.HeaderOriginalRoutingKey: origRK,
			},
		}
		pubCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		if err := p.retryPublisher.PublishBatch(pubCtx, []messaging.OutboundMessage{msg}); err == nil {
			_ = item.delivery.Ack(false)
			p.metrics.DLQPublishedTotal.WithLabelValues("retries_exhausted").Inc()
			p.log.Error(ctx, "message exceeded max retries; routed to dead-letter queue", map[string]any{
				"queue":       queueName,
				"event_id":    item.event.EventID,
				"retry_count": retries,
				"error":       cause.Error(),
			})
			return
		}
	}

	// Broker-level DLX fallback via Nack(requeue=false).
	_ = item.delivery.Nack(false, false)
	p.metrics.DLQPublishedTotal.WithLabelValues("retries_exhausted").Inc()
}

func (p *LogProcessor) runRetentionLoop(ctx context.Context) {
	ticker := time.NewTicker(p.cfg.RetentionInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			totalDeleted := 0
			for {
				purgeCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
				deleted, err := p.repo.PurgeExpired(purgeCtx, p.cfg.RetentionDays, p.cfg.RetentionBatchSize)
				cancel()
				if err != nil {
					p.log.Warn(ctx, "log retention cleanup failed", map[string]any{"error": err.Error()})
					break
				}
				totalDeleted += deleted
				if deleted < p.cfg.RetentionBatchSize {
					break
				}
			}
			if totalDeleted > 0 {
				p.log.Info(ctx, "log retention cleanup completed", map[string]any{
					"deleted_rows":   totalDeleted,
					"retention_days": p.cfg.RetentionDays,
				})
			}
		}
	}
}
