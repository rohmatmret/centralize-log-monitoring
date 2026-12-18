package messaging

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/clm-platform/clm/internal/logger"
)

// OutboundMessage represents a message to publish reliably to RabbitMQ.
type OutboundMessage struct {
	Exchange   string
	RoutingKey string
	MessageID  string
	Timestamp  time.Time
	Body       []byte
	Headers    amqp.Table
}

// Publisher defines the publishing contract used by the Log Ingestion Gateway
// and the Log Processor retry/DLQ publisher.
type Publisher interface {
	PublishBatch(ctx context.Context, msgs []OutboundMessage) error
	Ready(ctx context.Context) error
	Close() error
}

type pooledChannel struct {
	ch      *amqp.Channel
	returns chan amqp.Return
	closed  chan *amqp.Error
}

// ConfirmPublisher is a thread-safe, auto-reconnecting AMQP 0-9-1 publisher that
// enforces persistent delivery, mandatory routing, and broker publisher confirms.
type ConfirmPublisher struct {
	url          string
	exchange     string
	poolSize     int
	log          *logger.Logger

	connMu   sync.RWMutex
	conn     *amqp.Connection
	pool     chan *pooledChannel
	ready    atomic.Bool
	closed   atomic.Bool
	stopCh   chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
}

// NewConfirmPublisher dials RabbitMQ (if reachable immediately) and runs a background
// connection recovery loop so the service degrades gracefully when RabbitMQ restarts.
func NewConfirmPublisher(amqpURL, passiveCheckExchange string, poolSize int, log *logger.Logger) *ConfirmPublisher {
	if poolSize <= 0 {
		poolSize = 8
	}
	p := &ConfirmPublisher{
		url:      amqpURL,
		exchange: passiveCheckExchange,
		poolSize: poolSize,
		log:      log,
		stopCh:   make(chan struct{}),
	}

	// Best-effort initial connect so startup is fast if broker is already up.
	if err := p.connect(); err != nil && log != nil {
		log.Warn(context.Background(), "initial rabbitmq publisher connection failed; background reconnect active", map[string]any{
			"error": err.Error(),
		})
	}

	p.wg.Add(1)
	go p.reconnectLoop()
	return p
}

func (p *ConfirmPublisher) connect() error {
	conn, err := amqp.DialConfig(p.url, amqp.Config{
		Heartbeat: 10 * time.Second,
		Dial:      amqp.DefaultDial(5 * time.Second),
	})
	if err != nil {
		return err
	}

	pool := make(chan *pooledChannel, p.poolSize)
	for range p.poolSize {
		pc, err := p.openConfirmChannel(conn)
		if err != nil {
			_ = conn.Close()
			return err
		}
		pool <- pc
	}

	p.connMu.Lock()
	oldConn := p.conn
	p.conn = conn
	p.pool = pool
	p.ready.Store(true)
	p.connMu.Unlock()

	if oldConn != nil && !oldConn.IsClosed() {
		_ = oldConn.Close()
	}
	if p.log != nil {
		p.log.Info(context.Background(), "rabbitmq publisher connected", map[string]any{
			"channel_pool_size": p.poolSize,
		})
	}
	return nil
}

func (p *ConfirmPublisher) openConfirmChannel(conn *amqp.Connection) (*pooledChannel, error) {
	ch, err := conn.Channel()
	if err != nil {
		return nil, err
	}
	if err := ch.Confirm(false); err != nil {
		_ = ch.Close()
		return nil, fmt.Errorf("enable publisher confirms: %w", err)
	}
	if p.exchange != "" {
		if err := ch.ExchangeDeclarePassive(p.exchange, "topic", true, false, false, false, nil); err != nil {
			_ = ch.Close()
			return nil, fmt.Errorf("passive exchange check %q: %w", p.exchange, err)
		}
	}
	returns := ch.NotifyReturn(make(chan amqp.Return, 256))
	closed := ch.NotifyClose(make(chan *amqp.Error, 1))
	return &pooledChannel{
		ch:      ch,
		returns: returns,
		closed:  closed,
	}, nil
}

func (p *ConfirmPublisher) reconnectLoop() {
	defer p.wg.Done()
	backoff := 500 * time.Millisecond
	const maxBackoff = 5 * time.Second

	for {
		select {
		case <-p.stopCh:
			return
		default:
		}

		p.connMu.RLock()
		conn := p.conn
		p.connMu.RUnlock()

		if conn != nil && !conn.IsClosed() {
			notifyClose := conn.NotifyClose(make(chan *amqp.Error, 1))
			select {
			case <-p.stopCh:
				return
			case amqpErr := <-notifyClose:
				p.ready.Store(false)
				if p.closed.Load() {
					return
				}
				if p.log != nil {
					errMsg := "connection closed"
					if amqpErr != nil {
						errMsg = amqpErr.Error()
					}
					p.log.Warn(context.Background(), "rabbitmq publisher connection lost; reconnecting", map[string]any{
						"error": errMsg,
					})
				}
			}
		}

		if err := p.connect(); err != nil {
			p.ready.Store(false)
			select {
			case <-p.stopCh:
				return
			case <-time.After(backoff):
				backoff = min(backoff*2, maxBackoff)
			}
			continue
		}
		backoff = 500 * time.Millisecond
	}
}

// PublishBatch publishes all messages persistently with mandatory=true and awaits
// broker publisher confirms for EVERY message before returning nil.
func (p *ConfirmPublisher) PublishBatch(ctx context.Context, msgs []OutboundMessage) error {
	if len(msgs) == 0 {
		return nil
	}
	if p.closed.Load() {
		return errors.New("publisher is closed")
	}

	pc, pool, err := p.acquireChannel(ctx)
	if err != nil {
		return err
	}

	reusable := true
	defer func() {
		if !reusable {
			_ = pc.ch.Close()
			p.connMu.RLock()
			conn := p.conn
			p.connMu.RUnlock()
			if conn != nil && !conn.IsClosed() {
				if fresh, err := p.openConfirmChannel(conn); err == nil {
					pool <- fresh
					return
				}
			}
			// Mark disconnected so reconnect loop repairs pool cleanly.
			p.ready.Store(false)
			if conn != nil {
				_ = conn.Close()
			}
			return
		}
		pool <- pc
	}()

	// Drain any stale returns before publishing this batch.
	drainReturns(pc.returns)

	confirms := make([]*amqp.DeferredConfirmation, 0, len(msgs))
	msgIDs := make(map[string]struct{}, len(msgs))

	for _, m := range msgs {
		exchange := m.Exchange
		if exchange == "" {
			exchange = ExchangeLogs
		}
		ts := m.Timestamp
		if ts.IsZero() {
			ts = time.Now().UTC()
		}
		pub := amqp.Publishing{
			DeliveryMode: amqp.Persistent,
			ContentType:  "application/json",
			MessageId:    m.MessageID,
			Timestamp:    ts,
			Headers:      m.Headers,
			Body:         m.Body,
		}
		dc, err := pc.ch.PublishWithDeferredConfirmWithContext(
			ctx,
			exchange,
			m.RoutingKey,
			true,  // mandatory: surface unroutable messages via Basic.Return
			false, // immediate
			pub,
		)
		if err != nil {
			reusable = false
			return fmt.Errorf("amqp publish failed: %w", err)
		}
		confirms = append(confirms, dc)
		if m.MessageID != "" {
			msgIDs[m.MessageID] = struct{}{}
		}
	}

	// Await broker ack for every message in the batch.
	for i, dc := range confirms {
		acked, err := dc.WaitContext(ctx)
		if err != nil {
			reusable = false
			return fmt.Errorf("awaiting publisher confirm [%d/%d]: %w", i+1, len(confirms), err)
		}
		if !acked {
			return fmt.Errorf("broker NACKed message [%d/%d]", i+1, len(confirms))
		}
	}

	// RabbitMQ sends Basic.Return BEFORE Basic.Ack for mandatory unroutable messages,
	// so after all confirms have arrived, any unroutable return is already in pc.returns.
	select {
	case ret := <-pc.returns:
		return fmt.Errorf("unroutable message (exchange=%s routing_key=%s reply=%d %s msg_id=%s)",
			ret.Exchange, ret.RoutingKey, ret.ReplyCode, ret.ReplyText, ret.MessageId)
	default:
	}

	// Verify channel did not close mid-batch.
	select {
	case chErr := <-pc.closed:
		reusable = false
		if chErr != nil {
			return fmt.Errorf("amqp channel closed during publish: %w", chErr)
		}
		return errors.New("amqp channel closed during publish")
	default:
	}

	_ = msgIDs
	return nil
}

func (p *ConfirmPublisher) acquireChannel(ctx context.Context) (*pooledChannel, chan *pooledChannel, error) {
	p.connMu.RLock()
	conn := p.conn
	pool := p.pool
	p.connMu.RUnlock()

	if !p.ready.Load() || conn == nil || conn.IsClosed() || pool == nil {
		return nil, nil, errors.New("rabbitmq connection unavailable")
	}

	select {
	case pc := <-pool:
		if pc.ch.IsClosed() {
			fresh, err := p.openConfirmChannel(conn)
			if err != nil {
				p.ready.Store(false)
				return nil, nil, fmt.Errorf("reopen confirm channel: %w", err)
			}
			return fresh, pool, nil
		}
		return pc, pool, nil
	case <-ctx.Done():
		return nil, nil, fmt.Errorf("timed out waiting for publisher channel: %w", ctx.Err())
	}
}

func drainReturns(ch chan amqp.Return) {
	for {
		select {
		case <-ch:
		default:
			return
		}
	}
}

// Ready returns nil when the AMQP connection is open and healthy.
func (p *ConfirmPublisher) Ready(_ context.Context) error {
	p.connMu.RLock()
	conn := p.conn
	p.connMu.RUnlock()
	if !p.ready.Load() || conn == nil || conn.IsClosed() {
		return errors.New("rabbitmq publisher disconnected")
	}
	return nil
}

// Close gracefully terminates the background reconnect loop and closes the connection.
func (p *ConfirmPublisher) Close() error {
	p.closed.Store(true)
	p.ready.Store(false)
	p.stopOnce.Do(func() { close(p.stopCh) })

	p.connMu.Lock()
	conn := p.conn
	p.conn = nil
	p.connMu.Unlock()

	var err error
	if conn != nil && !conn.IsClosed() {
		err = conn.Close()
	}
	p.wg.Wait()
	return err
}
