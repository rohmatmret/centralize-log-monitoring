package messaging

import (
	"strings"
	"testing"
)

func TestBuildAMQPURLAndRetryHeaders(t *testing.T) {
	u := BuildAMQPURL("rabbitmq", "5672", "clm_gateway", "p@ss:word!", "clm")
	if !strings.HasPrefix(u, "amqp://clm_gateway:") || !strings.HasSuffix(u, "@rabbitmq:5672/clm") {
		t.Fatalf("unexpected AMQP URL: %s", u)
	}
	if strings.Contains(u, "p@ss:word!") {
		t.Fatalf("password should be URL-escaped in AMQP URL: %s", u)
	}

	if got := RetryCountFromHeaders(nil); got != 0 {
		t.Fatalf("expected 0 for nil headers, got %d", got)
	}
	if got := RetryCountFromHeaders(map[string]any{HeaderRetryCount: int32(3)}); got != 3 {
		t.Fatalf("expected 3 for int32 header, got %d", got)
	}
	if got := RetryCountFromHeaders(map[string]any{HeaderRetryCount: int64(5)}); got != 5 {
		t.Fatalf("expected 5 for int64 header, got %d", got)
	}
}
