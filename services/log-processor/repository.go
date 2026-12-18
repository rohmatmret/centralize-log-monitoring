package main

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/clm-platform/clm/internal/models"
)

// LogRepository abstracts PostgreSQL persistence for testability.
type LogRepository interface {
	InsertBatch(ctx context.Context, events []models.LogEvent) (inserted int, duplicates int, err error)
	Ping(ctx context.Context) error
	PurgeExpired(ctx context.Context, retentionDays, batchSize int) (int, error)
	Close()
}

// PostgresRepository persists normalized log batches idempotently using pgxpool.
type PostgresRepository struct {
	pool *pgxpool.Pool
}

// NewPostgresRepository initializes a bounded pgxpool connection pool.
func NewPostgresRepository(ctx context.Context, dsn string, maxConns, minConns int32) (*PostgresRepository, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse postgres dsn: %w", err)
	}
	if maxConns <= 0 {
		maxConns = 20
	}
	if minConns < 0 {
		minConns = 2
	}
	cfg.MaxConns = maxConns
	cfg.MinConns = minConns
	cfg.MaxConnLifetime = 30 * time.Minute
	cfg.MaxConnIdleTime = 5 * time.Minute
	cfg.HealthCheckPeriod = 15 * time.Second

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("create pgx pool: %w", err)
	}
	return &PostgresRepository{pool: pool}, nil
}

const insertLogSQL = `
INSERT INTO clm_logs (
    event_id, timestamp, service_name, environment, level, category,
    message, trace_id, span_id, correlation_id, order_id, container_id, metadata
) VALUES (
    $1, $2, $3, $4, $5, $6,
    $7, $8, $9, $10, $11, $12, $13
)
ON CONFLICT (event_id) DO NOTHING`

// InsertBatch persists a batch of LogEvents inside a single atomic transaction.
// Duplicate event_ids are ignored cleanly via ON CONFLICT (event_id) DO NOTHING.
func (r *PostgresRepository) InsertBatch(ctx context.Context, events []models.LogEvent) (int, int, error) {
	if len(events) == 0 {
		return 0, 0, nil
	}

	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return 0, 0, fmt.Errorf("begin tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	batch := &pgx.Batch{}
	for _, ev := range events {
		metaJSON, err := json.Marshal(ev.Metadata)
		if err != nil {
			metaJSON = []byte("{}")
		}
		batch.Queue(
			insertLogSQL,
			ev.EventID,
			ev.Timestamp.UTC(),
			ev.ServiceName,
			ev.Environment,
			string(ev.Level),
			string(ev.Category),
			ev.Message,
			nullableString(ev.TraceID),
			nullableString(ev.SpanID),
			nullableString(ev.CorrelationID),
			nullableString(ev.OrderID),
			nullableString(ev.ContainerID),
			metaJSON,
		)
	}

	br := tx.SendBatch(ctx, batch)
	inserted := 0
	duplicates := 0
	for i := range events {
		tag, execErr := br.Exec()
		if execErr != nil {
			_ = br.Close()
			return 0, 0, fmt.Errorf("exec batch item %d (event_id=%s): %w", i, events[i].EventID, execErr)
		}
		if tag.RowsAffected() == 1 {
			inserted++
		} else {
			duplicates++
		}
	}
	if err := br.Close(); err != nil {
		return 0, 0, fmt.Errorf("close batch results: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, 0, fmt.Errorf("commit tx: %w", err)
	}
	return inserted, duplicates, nil
}

// Ping verifies PostgreSQL connectivity.
func (r *PostgresRepository) Ping(ctx context.Context) error {
	return r.pool.Ping(ctx)
}

// PurgeExpired removes log rows older than retentionDays in a bounded batch.
func (r *PostgresRepository) PurgeExpired(ctx context.Context, retentionDays, batchSize int) (int, error) {
	if retentionDays <= 0 {
		return 0, nil
	}
	if batchSize <= 0 {
		batchSize = 10000
	}
	var deleted int
	interval := fmt.Sprintf("%d days", retentionDays)
	err := r.pool.QueryRow(ctx, "SELECT purge_expired_logs($1::interval, $2)", interval, batchSize).Scan(&deleted)
	return deleted, err
}

// Close closes the underlying connection pool.
func (r *PostgresRepository) Close() {
	r.pool.Close()
}

func nullableString(s string) any {
	if s == "" {
		return nil
	}
	return s
}
