package logger

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/clm-platform/clm/internal/models"
)

// Options configures a structured JSON stdout Logger.
type Options struct {
	ServiceName     string
	Environment     string
	Level           string  // DEBUG, INFO, WARN, ERROR
	DebugSampleRate float64 // 0.0 to 1.0; applies ONLY to DEBUG logs
	Output          io.Writer
}

// Logger emits canonical single-line JSON log events to stdout.
// Business microservices use this logger exclusively and never connect
// directly to RabbitMQ or PostgreSQL.
type Logger struct {
	serviceName     string
	environment     string
	minLevel        int
	debugSamplePerm int64 // scaled 0..1000 for lock-free deterministic sampling
	debugCounter    atomic.Uint64
	mu              sync.Mutex
	out             io.Writer
}

const (
	sevDebug = 0
	sevInfo  = 1
	sevWarn  = 2
	sevError = 3
)

func levelSeverity(lvl models.LogLevel) int {
	switch lvl {
	case models.LevelDebug:
		return sevDebug
	case models.LevelInfo:
		return sevInfo
	case models.LevelWarn:
		return sevWarn
	case models.LevelError:
		return sevError
	default:
		return sevInfo
	}
}

// New creates a structured JSON Logger writing to os.Stdout by default.
func New(opts Options) *Logger {
	out := opts.Output
	if out == nil {
		out = os.Stdout
	}
	env := opts.Environment
	if env == "" {
		env = "local"
	}
	lvl, ok := models.ParseLogLevel(opts.Level)
	if !ok {
		lvl = models.LevelInfo
	}

	rate := opts.DebugSampleRate
	if rate < 0 {
		rate = 0
	}
	if rate > 1 {
		rate = 1
	}

	return &Logger{
		serviceName:     opts.ServiceName,
		environment:     env,
		minLevel:        levelSeverity(lvl),
		debugSamplePerm: int64(rate * 1000),
		out:             out,
	}
}

// Debug emits a DEBUG log subject to LOG_LEVEL and DebugSampleRate.
func (l *Logger) Debug(ctx context.Context, msg string, metadata map[string]any) {
	if l.minLevel > sevDebug {
		return
	}
	if l.debugSamplePerm <= 0 {
		return
	}
	if l.debugSamplePerm < 1000 {
		n := l.debugCounter.Add(1) - 1
		if int64(n%1000) >= l.debugSamplePerm {
			return
		}
	}
	l.emit(ctx, models.LevelDebug, models.CategoryApplication, msg, metadata)
}

// Info emits an INFO application log (never sampled).
func (l *Logger) Info(ctx context.Context, msg string, metadata map[string]any) {
	if l.minLevel > sevInfo {
		return
	}
	l.emit(ctx, models.LevelInfo, models.CategoryApplication, msg, metadata)
}

// Warn emits a WARN application log (never sampled).
func (l *Logger) Warn(ctx context.Context, msg string, metadata map[string]any) {
	if l.minLevel > sevWarn {
		return
	}
	l.emit(ctx, models.LevelWarn, models.CategoryApplication, msg, metadata)
}

// Error emits an ERROR log. ERROR logs are NEVER sampled or suppressed by log level.
func (l *Logger) Error(ctx context.Context, msg string, metadata map[string]any) {
	l.emit(ctx, models.LevelError, models.CategoryError, msg, metadata)
}

// Audit emits an AUDIT log for critical business state transitions.
// AUDIT logs are NEVER sampled or suppressed by log level.
func (l *Logger) Audit(ctx context.Context, msg string, metadata map[string]any) {
	l.emit(ctx, models.LevelInfo, models.CategoryAudit, msg, metadata)
}

func (l *Logger) emit(ctx context.Context, level models.LogLevel, category models.LogCategory, msg string, metadata map[string]any) {
	tc := TraceContextFrom(ctx)
	orderID := OrderIDFrom(ctx)

	if metadata == nil {
		metadata = map[string]any{}
	}

	ev := models.LogEvent{
		EventID:       models.NewEventID(),
		Timestamp:     time.Now().UTC(),
		ServiceName:   l.serviceName,
		Environment:   l.environment,
		Level:         level,
		Category:      category,
		Message:       msg,
		TraceID:       tc.TraceID,
		SpanID:        tc.SpanID,
		CorrelationID: tc.CorrelationID,
		OrderID:       orderID,
		Metadata:      metadata,
	}

	b, err := json.Marshal(ev)
	if err != nil {
		return
	}
	b = append(b, '\n')

	l.mu.Lock()
	_, _ = l.out.Write(b)
	l.mu.Unlock()
}
