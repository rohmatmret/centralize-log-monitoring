package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os/signal"
	"syscall"
	"time"

	"github.com/clm-platform/clm/internal/config"
	"github.com/clm-platform/clm/internal/logger"
	"github.com/clm-platform/clm/internal/messaging"
	"github.com/clm-platform/clm/internal/middleware"
	"github.com/clm-platform/clm/internal/telemetry"
	"github.com/clm-platform/clm/internal/tracing"
)

func main() {
	port := config.String("PROCESSOR_PORT", "8085")
	env := config.String("ENVIRONMENT", "local")

	log := logger.New(logger.Options{
		ServiceName:     "log-processor",
		Environment:     env,
		Level:           config.String("LOG_LEVEL", "INFO"),
		DebugSampleRate: config.Float64("LOG_DEBUG_SAMPLE_RATE", 0.1),
	})

	rmqPass, err := config.MustString("RABBITMQ_PROCESSOR_PASSWORD")
	if err != nil {
		log.Error(context.Background(), "missing RABBITMQ_PROCESSOR_PASSWORD", map[string]any{"error": err.Error()})
		return
	}
	pgPass, err := config.MustString("POSTGRES_PROCESSOR_PASSWORD")
	if err != nil {
		log.Error(context.Background(), "missing POSTGRES_PROCESSOR_PASSWORD", map[string]any{"error": err.Error()})
		return
	}

	amqpURL := messaging.BuildAMQPURL(
		config.String("RABBITMQ_HOST", "rabbitmq"),
		config.String("RABBITMQ_PORT", "5672"),
		config.String("RABBITMQ_PROCESSOR_USER", "clm_processor"),
		rmqPass,
		config.String("RABBITMQ_VHOST", "clm"),
	)

	pgURL := &url.URL{
		Scheme: "postgres",
		User:   url.UserPassword(config.String("POSTGRES_PROCESSOR_USER", "clm_processor"), pgPass),
		Host:   fmt.Sprintf("%s:%s", config.String("POSTGRES_HOST", "postgres"), config.String("POSTGRES_PORT", "5432")),
		Path:   "/" + config.String("POSTGRES_DB", "clm_logs_db"),
	}
	q := pgURL.Query()
	q.Set("sslmode", config.String("POSTGRES_SSLMODE", "disable"))
	pgURL.RawQuery = q.Encode()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	tracerProv, err := tracing.Init(ctx, tracing.Config{
		ServiceName:  "log-processor",
		Environment:  env,
		OTLPEndpoint: config.String("OTEL_EXPORTER_OTLP_ENDPOINT", ""),
		SampleRatio:  config.Float64("OTEL_TRACES_SAMPLER_ARG", 0.2),
		Enabled:      config.Bool("OTEL_TRACING_ENABLED", true),
	})
	if err != nil {
		log.Warn(ctx, "failed to initialize opentelemetry tracing; continuing without export", map[string]any{"error": err.Error()})
	}

	repo, err := NewPostgresRepository(
		ctx,
		pgURL.String(),
		int32(config.Int("POSTGRES_MAX_CONNS", 20)),
		int32(config.Int("POSTGRES_MIN_CONNS", 2)),
	)
	if err != nil {
		log.Error(ctx, "failed to initialize postgres repository", map[string]any{"error": err.Error()})
		return
	}
	defer repo.Close()

	retryPub := messaging.NewConfirmPublisher(amqpURL, "", 2, log)
	defer retryPub.Close()

	reg := telemetry.NewRegistry()
	metrics := telemetry.NewProcessorMetrics(reg)

	cfg := ProcessorConfig{
		Environment:          env,
		PrefetchCount:        config.Int("PROCESSOR_PREFETCH_COUNT", 200),
		BatchSize:            config.Int("PROCESSOR_BATCH_SIZE", 100),
		FlushInterval:        config.Duration("PROCESSOR_FLUSH_INTERVAL", 500*time.Millisecond),
		AppWorkers:           config.Int("PROCESSOR_APP_WORKERS", 2),
		ErrorWorkers:         config.Int("PROCESSOR_ERROR_WORKERS", 2),
		MaxRetries:           config.Int("PROCESSOR_MAX_RETRIES", 5),
		DBRetryInitial:       config.Duration("PROCESSOR_DB_RETRY_INITIAL", 500*time.Millisecond),
		DBRetryMax:           config.Duration("PROCESSOR_DB_RETRY_MAX", 10*time.Second),
		RetentionDays:        config.Int("PROCESSOR_RETENTION_DAYS", 7),
		RetentionInterval:    config.Duration("PROCESSOR_RETENTION_INTERVAL", time.Hour),
		RetentionBatchSize:   config.Int("PROCESSOR_RETENTION_BATCH_SIZE", 10000),
		EnableFaultInjection: config.Bool("PROCESSOR_ENABLE_FAULT_INJECTION", false),
	}

	proc := NewLogProcessor(cfg, amqpURL, repo, retryPub, log, metrics)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", middleware.HealthHandler("log-processor"))
	mux.HandleFunc("GET /ready", middleware.ReadyHandler("log-processor", map[string]middleware.ReadyCheck{
		"processor": proc.Ready,
	}))
	mux.Handle("GET /metrics", telemetry.MetricsHandler(reg))

	httpServer := &http.Server{
		Addr:              ":" + port,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
	}

	go func() {
		log.Info(context.Background(), "log processor started", map[string]any{
			"port":            port,
			"batch_size":      cfg.BatchSize,
			"prefetch":        cfg.PrefetchCount,
			"app_workers":     cfg.AppWorkers,
			"error_workers":   cfg.ErrorWorkers,
			"fault_injection": cfg.EnableFaultInjection,
		})
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error(context.Background(), "log processor metrics server failed", map[string]any{"error": err.Error()})
			stop()
		}
	}()

	proc.Run(ctx)

	log.Info(context.Background(), "log processor shutting down", nil)
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		log.Error(context.Background(), "log processor forced shutdown", map[string]any{"error": err.Error()})
	}
	if err := tracerProv.Shutdown(shutdownCtx); err != nil {
		log.Warn(context.Background(), "tracing shutdown warning", map[string]any{"error": err.Error()})
	}
}
