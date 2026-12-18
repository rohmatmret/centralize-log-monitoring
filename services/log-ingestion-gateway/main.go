package main

import (
	"context"
	"errors"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"github.com/clm-platform/clm/internal/config"
	"github.com/clm-platform/clm/internal/logger"
	"github.com/clm-platform/clm/internal/messaging"
	"github.com/clm-platform/clm/internal/telemetry"
	"github.com/clm-platform/clm/internal/tracing"
)

func main() {
	port := config.String("GATEWAY_PORT", "8084")
	env := config.String("ENVIRONMENT", "local")

	log := logger.New(logger.Options{
		ServiceName:     "log-ingestion-gateway",
		Environment:     env,
		Level:           config.String("LOG_LEVEL", "INFO"),
		DebugSampleRate: config.Float64("LOG_DEBUG_SAMPLE_RATE", 0.1),
	})

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	tracerProv, err := tracing.Init(ctx, tracing.Config{
		ServiceName:  "log-ingestion-gateway",
		Environment:  env,
		OTLPEndpoint: config.String("OTEL_EXPORTER_OTLP_ENDPOINT", ""),
		SampleRatio:  config.Float64("OTEL_TRACES_SAMPLER_ARG", 0.2),
		Enabled:      config.Bool("OTEL_TRACING_ENABLED", true),
	})
	if err != nil {
		log.Warn(ctx, "failed to initialize opentelemetry tracing; continuing without export", map[string]any{"error": err.Error()})
	}

	rmqPass, err := config.MustString("RABBITMQ_GATEWAY_PASSWORD")
	if err != nil {
		log.Error(context.Background(), "missing required rabbitmq configuration", map[string]any{"error": err.Error()})
		return
	}

	amqpURL := messaging.BuildAMQPURL(
		config.String("RABBITMQ_HOST", "rabbitmq"),
		config.String("RABBITMQ_PORT", "5672"),
		config.String("RABBITMQ_GATEWAY_USER", "clm_gateway"),
		rmqPass,
		config.String("RABBITMQ_VHOST", "clm"),
	)

	publisher := messaging.NewConfirmPublisher(
		amqpURL,
		messaging.ExchangeLogs,
		config.Int("GATEWAY_AMQP_CHANNEL_POOL", 8),
		log,
	)
	defer publisher.Close()

	reg := telemetry.NewRegistry()
	cfg := GatewayConfig{
		Environment:       env,
		MaxBodyBytes:      config.Int64("GATEWAY_MAX_BODY_BYTES", 5<<20),
		MaxInFlight:       config.Int("GATEWAY_MAX_IN_FLIGHT", 64),
		PublishTimeout:    config.Duration("GATEWAY_PUBLISH_TIMEOUT", 5*time.Second),
		PublishMaxRetries: config.Int("GATEWAY_PUBLISH_MAX_RETRIES", 3),
	}
	srv := NewGatewayServer(cfg, publisher, log, reg)

	httpServer := &http.Server{
		Addr:              ":" + port,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	go func() {
		log.Info(context.Background(), "log ingestion gateway started", map[string]any{
			"port":          port,
			"max_in_flight": cfg.MaxInFlight,
			"max_body_mb":   cfg.MaxBodyBytes / (1 << 20),
		})
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error(context.Background(), "log ingestion gateway failed", map[string]any{"error": err.Error()})
			stop()
		}
	}()

	<-ctx.Done()
	log.Info(context.Background(), "log ingestion gateway shutting down", nil)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		log.Error(context.Background(), "log ingestion gateway forced shutdown", map[string]any{"error": err.Error()})
	}
	if err := tracerProv.Shutdown(shutdownCtx); err != nil {
		log.Warn(context.Background(), "tracing shutdown warning", map[string]any{"error": err.Error()})
	}
}
