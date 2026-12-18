package telemetry

import (
	"net/http"
	"strconv"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// NewRegistry builds a Prometheus registry with Go runtime and process metrics.
func NewRegistry() *prometheus.Registry {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	return reg
}

// MetricsHandler returns an HTTP handler exposing the given Prometheus registry.
func MetricsHandler(reg *prometheus.Registry) http.Handler {
	return promhttp.HandlerFor(reg, promhttp.HandlerOpts{
		EnableOpenMetrics: true,
	})
}

// StatusClass buckets HTTP status codes into low-cardinality classes.
func StatusClass(code int) string {
	switch {
	case code >= 200 && code < 300:
		return "2xx"
	case code >= 300 && code < 400:
		return "3xx"
	case code >= 400 && code < 500:
		return "4xx"
	case code >= 500:
		return "5xx"
	default:
		return "unknown"
	}
}

// StatusCodeLabel returns a bounded HTTP status code string for standard codes.
func StatusCodeLabel(code int) string {
	if code < 100 || code > 599 {
		return "unknown"
	}
	return strconv.Itoa(code)
}

// AppMetrics holds low-cardinality application metrics exposed by business microservices.
// Labels strictly exclude high-cardinality identifiers (order_id, trace_id, user_id, raw URLs).
type AppMetrics struct {
	HTTPRequestsTotal          *prometheus.CounterVec
	HTTPRequestDurationSeconds *prometheus.HistogramVec
	HTTPRequestsInFlight       *prometheus.GaugeVec
	ApplicationErrorsTotal     *prometheus.CounterVec
	BusinessOperationsTotal    *prometheus.CounterVec
	BusinessOperationDuration  *prometheus.HistogramVec
}

// NewAppMetrics registers all required application metrics on reg.
func NewAppMetrics(reg prometheus.Registerer, service string) *AppMetrics {
	constLabels := prometheus.Labels{"service": service}

	m := &AppMetrics{
		HTTPRequestsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name:        "http_requests_total",
			Help:        "Total number of HTTP requests handled by route template, method, and status code.",
			ConstLabels: constLabels,
		}, []string{"method", "route", "status_code", "status_class"}),

		HTTPRequestDurationSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:        "http_request_duration_seconds",
			Help:        "HTTP request latency distribution in seconds.",
			ConstLabels: constLabels,
			Buckets:     []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5},
		}, []string{"method", "route"}),

		HTTPRequestsInFlight: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name:        "http_requests_in_flight",
			Help:        "Current number of in-flight HTTP requests.",
			ConstLabels: constLabels,
		}, []string{"route"}),

		ApplicationErrorsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name:        "application_errors_total",
			Help:        "Total number of application-level errors by error type.",
			ConstLabels: constLabels,
		}, []string{"error_type"}),

		BusinessOperationsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name:        "business_operations_total",
			Help:        "Total number of domain operations by operation name and outcome.",
			ConstLabels: constLabels,
		}, []string{"operation", "outcome"}),

		BusinessOperationDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:        "business_operation_duration_seconds",
			Help:        "Latency distribution of domain operations in seconds.",
			ConstLabels: constLabels,
			Buckets:     []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5},
		}, []string{"operation"}),
	}

	reg.MustRegister(
		m.HTTPRequestsTotal,
		m.HTTPRequestDurationSeconds,
		m.HTTPRequestsInFlight,
		m.ApplicationErrorsTotal,
		m.BusinessOperationsTotal,
		m.BusinessOperationDuration,
	)
	return m
}

// GatewayMetrics holds Prometheus metrics for the Go Log Ingestion Gateway.
type GatewayMetrics struct {
	IngestionRequestsTotal        *prometheus.CounterVec
	IngestionRecordsTotal         *prometheus.CounterVec
	RabbitMQPublishSuccessTotal   *prometheus.CounterVec
	RabbitMQPublishErrorsTotal    *prometheus.CounterVec
	IngestionRequestDuration      *prometheus.HistogramVec
	IngestionInFlight             prometheus.Gauge
}

// NewGatewayMetrics registers gateway metrics on reg.
func NewGatewayMetrics(reg prometheus.Registerer) *GatewayMetrics {
	constLabels := prometheus.Labels{"service": "log-ingestion-gateway"}

	m := &GatewayMetrics{
		IngestionRequestsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name:        "log_ingestion_requests_total",
			Help:        "Total HTTP ingestion requests received by status code and outcome.",
			ConstLabels: constLabels,
		}, []string{"status_code", "outcome"}),

		IngestionRecordsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name:        "log_ingestion_records_total",
			Help:        "Total log records processed by the ingestion gateway by source service and outcome.",
			ConstLabels: constLabels,
		}, []string{"source_service", "level", "outcome"}),

		RabbitMQPublishSuccessTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name:        "rabbitmq_publish_success_total",
			Help:        "Total log events confirmed published to RabbitMQ by routing key.",
			ConstLabels: constLabels,
		}, []string{"routing_key"}),

		RabbitMQPublishErrorsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name:        "rabbitmq_publish_errors_total",
			Help:        "Total RabbitMQ publish failures by error type.",
			ConstLabels: constLabels,
		}, []string{"error_type"}),

		IngestionRequestDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:        "log_ingestion_request_duration_seconds",
			Help:        "End-to-end HTTP ingestion request duration (including broker confirm) in seconds.",
			ConstLabels: constLabels,
			Buckets:     []float64{0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5},
		}, []string{"outcome"}),

		IngestionInFlight: prometheus.NewGauge(prometheus.GaugeOpts{
			Name:        "log_ingestion_requests_in_flight",
			Help:        "Current number of in-flight log ingestion requests.",
			ConstLabels: constLabels,
		}),
	}

	reg.MustRegister(
		m.IngestionRequestsTotal,
		m.IngestionRecordsTotal,
		m.RabbitMQPublishSuccessTotal,
		m.RabbitMQPublishErrorsTotal,
		m.IngestionRequestDuration,
		m.IngestionInFlight,
	)
	return m
}

// ProcessorMetrics holds Prometheus metrics for the Go Log Processor worker.
type ProcessorMetrics struct {
	MessagesConsumedTotal  *prometheus.CounterVec
	ProcessingErrorsTotal  *prometheus.CounterVec
	PersistenceSuccess     *prometheus.CounterVec
	PersistenceErrors      *prometheus.CounterVec
	ProcessingDuration     *prometheus.HistogramVec
	BatchSize              *prometheus.HistogramVec
	DuplicatesSkippedTotal prometheus.Counter
	DLQPublishedTotal      *prometheus.CounterVec
	RetriesScheduledTotal  *prometheus.CounterVec
}

// NewProcessorMetrics registers log processor metrics on reg.
func NewProcessorMetrics(reg prometheus.Registerer) *ProcessorMetrics {
	constLabels := prometheus.Labels{"service": "log-processor"}

	m := &ProcessorMetrics{
		MessagesConsumedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name:        "rabbitmq_messages_consumed_total",
			Help:        "Total RabbitMQ deliveries received by queue name.",
			ConstLabels: constLabels,
		}, []string{"queue"}),

		ProcessingErrorsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name:        "rabbitmq_processing_errors_total",
			Help:        "Total log processing errors by queue and error type.",
			ConstLabels: constLabels,
		}, []string{"queue", "error_type"}),

		PersistenceSuccess: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name:        "log_persistence_success_total",
			Help:        "Total log records persisted into PostgreSQL by queue.",
			ConstLabels: constLabels,
		}, []string{"queue"}),

		PersistenceErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name:        "log_persistence_errors_total",
			Help:        "Total PostgreSQL persistence errors by error type.",
			ConstLabels: constLabels,
		}, []string{"error_type"}),

		ProcessingDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:        "log_processing_duration_seconds",
			Help:        "Time taken to process and persist a log batch in seconds.",
			ConstLabels: constLabels,
			Buckets:     []float64{0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5},
		}, []string{"queue"}),

		BatchSize: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:        "log_batch_size",
			Help:        "Distribution of batch sizes flushed to PostgreSQL.",
			ConstLabels: constLabels,
			Buckets:     []float64{1, 5, 10, 25, 50, 100, 200, 500},
		}, []string{"queue"}),

		DuplicatesSkippedTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name:        "log_persistence_duplicates_skipped_total",
			Help:        "Total duplicate log events safely skipped by idempotent event_id upsert.",
			ConstLabels: constLabels,
		}),

		DLQPublishedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name:        "rabbitmq_dlq_routed_total",
			Help:        "Total messages routed to the dead-letter queue by reason.",
			ConstLabels: constLabels,
		}, []string{"reason"}),

		RetriesScheduledTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name:        "rabbitmq_retries_scheduled_total",
			Help:        "Total messages scheduled for delayed retry by queue.",
			ConstLabels: constLabels,
		}, []string{"queue"}),
	}

	reg.MustRegister(
		m.MessagesConsumedTotal,
		m.ProcessingErrorsTotal,
		m.PersistenceSuccess,
		m.PersistenceErrors,
		m.ProcessingDuration,
		m.BatchSize,
		m.DuplicatesSkippedTotal,
		m.DLQPublishedTotal,
		m.RetriesScheduledTotal,
	)
	return m
}
