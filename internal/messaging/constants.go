package messaging

import (
	"fmt"
	"net/url"
)

// RabbitMQ topology constants matching deployments/rabbitmq/init-topology.sh.
const (
	ExchangeLogs  = "clm.logs.exchange"
	ExchangeDLX   = "clm.logs.dlx"
	ExchangeRetry = "clm.logs.retry.exchange"

	QueueApplication = "clm.logs.queue"
	QueueError       = "clm.logs.error.queue"
	QueueRetry       = "clm.logs.retry.queue"
	QueueDLQ         = "clm.logs.dlq"

	RoutingKeyDLQ = "logs.dlq"

	HeaderRetryCount         = "x-retry-count"
	HeaderFailureReason      = "x-failure-reason"
	HeaderOriginalQueue      = "x-original-queue"
	HeaderOriginalRoutingKey = "x-original-routing-key"
)

// BuildAMQPURL constructs a properly escaped AMQP 0-9-1 connection URL.
func BuildAMQPURL(host, port, user, password, vhost string) string {
	u := &url.URL{
		Scheme: "amqp",
		User:   url.UserPassword(user, password),
		Host:   fmt.Sprintf("%s:%s", host, port),
		Path:   "/" + vhost,
	}
	return u.String()
}

// RetryCountFromHeaders safely extracts x-retry-count from AMQP message headers.
func RetryCountFromHeaders(headers map[string]any) int {
	if headers == nil {
		return 0
	}
	v, ok := headers[HeaderRetryCount]
	if !ok || v == nil {
		return 0
	}
	switch n := v.(type) {
	case int:
		return n
	case int32:
		return int(n)
	case int64:
		return int(n)
	case uint32:
		return int(n)
	case float64:
		return int(n)
	default:
		return 0
	}
}
