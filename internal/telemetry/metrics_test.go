package telemetry

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestMetricsRegistrationAndExposure(t *testing.T) {
	reg := NewRegistry()
	app := NewAppMetrics(reg, "order-service")
	app.HTTPRequestsTotal.WithLabelValues("POST", "/api/v1/orders", "201", "2xx").Inc()
	app.BusinessOperationsTotal.WithLabelValues("create_order", "success").Inc()

	rec := httptest.NewRecorder()
	MetricsHandler(reg).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	body := rec.Body.String()
	for _, metric := range []string{
		"http_requests_total",
		"business_operations_total",
		`service="order-service"`,
	} {
		if !strings.Contains(body, metric) {
			t.Fatalf("expected metric %q in /metrics output", metric)
		}
	}
}

func TestGatewayAndProcessorMetricsRegistration(t *testing.T) {
	reg1 := NewRegistry()
	gw := NewGatewayMetrics(reg1)
	gw.RabbitMQPublishSuccessTotal.WithLabelValues("logs.application").Inc()

	reg2 := NewRegistry()
	proc := NewProcessorMetrics(reg2)
	proc.PersistenceSuccess.WithLabelValues("clm.logs.queue").Add(10)
	proc.BatchSize.WithLabelValues("clm.logs.queue").Observe(10)

	if StatusClass(201) != "2xx" || StatusClass(404) != "4xx" || StatusClass(503) != "5xx" {
		t.Fatalf("unexpected StatusClass mapping")
	}
}
