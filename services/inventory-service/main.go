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
	"github.com/clm-platform/clm/internal/telemetry"
	"github.com/clm-platform/clm/internal/tracing"
)

func main() {
	port := config.String("INVENTORY_SERVICE_PORT", "8083")
	env := config.String("ENVIRONMENT", "local")

	log := logger.New(logger.Options{
		ServiceName:     "inventory-service",
		Environment:     env,
		Level:           config.String("LOG_LEVEL", "INFO"),
		DebugSampleRate: config.Float64("LOG_DEBUG_SAMPLE_RATE", 0.2),
	})

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	tracerProv, err := tracing.Init(ctx, tracing.Config{
		ServiceName:  "inventory-service",
		Environment:  env,
		OTLPEndpoint: config.String("OTEL_EXPORTER_OTLP_ENDPOINT", ""),
		SampleRatio:  config.Float64("OTEL_TRACES_SAMPLER_ARG", 1.0),
		Enabled:      config.Bool("OTEL_TRACING_ENABLED", true),
	})
	if err != nil {
		log.Warn(ctx, "failed to initialize opentelemetry tracing; continuing without export", map[string]any{"error": err.Error()})
	}

	reg := telemetry.NewRegistry()
	srv := NewInventoryServer(InventoryConfig{
		ConflictRate:    config.Float64("INVENTORY_CONFLICT_RATE", 0.03),
		MaxReservations: config.Int("INVENTORY_MAX_RESERVATIONS", 50000),
		MaxBodyBytes:    config.Int64("HTTP_MAX_BODY_BYTES", 1<<20),
	}, log, reg)

	httpServer := &http.Server{
		Addr:              ":" + port,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	go func() {
		log.Info(context.Background(), "inventory service started", map[string]any{
			"port":          port,
			"conflict_rate": srv.conflictRate,
		})
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error(context.Background(), "inventory service failed", map[string]any{"error": err.Error()})
			stop()
		}
	}()

	<-ctx.Done()
	log.Info(context.Background(), "inventory service shutting down", nil)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		log.Error(context.Background(), "inventory service forced shutdown", map[string]any{"error": err.Error()})
	}
	if err := tracerProv.Shutdown(shutdownCtx); err != nil {
		log.Warn(context.Background(), "tracing shutdown warning", map[string]any{"error": err.Error()})
	}
}
