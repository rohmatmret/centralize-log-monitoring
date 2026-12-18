package models

import (
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestLogEventNormalizeAndRouting(t *testing.T) {
	ts := time.Date(2026, 12, 18, 3, 15, 22, 0, time.UTC)

	t.Run("normalizes missing event_id deterministically", func(t *testing.T) {
		e1 := LogEvent{
			Timestamp:   ts,
			ServiceName: "order-service",
			Level:       "info",
			Message:     "order created",
			OrderID:     "ord-1",
		}
		e2 := LogEvent{
			Timestamp:   ts,
			ServiceName: "order-service",
			Level:       "INFO",
			Message:     "order created",
			OrderID:     "ord-1",
		}

		if err := e1.Normalize("local"); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if err := e2.Normalize("local"); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if e1.EventID != e2.EventID {
			t.Fatalf("expected deterministic event_id match, got %s vs %s", e1.EventID, e2.EventID)
		}
		if _, err := uuid.Parse(e1.EventID); err != nil {
			t.Fatalf("expected valid UUID, got %q: %v", e1.EventID, err)
		}
		if e1.RoutingKey() != RoutingKeyApplication {
			t.Fatalf("expected routing key %s, got %s", RoutingKeyApplication, e1.RoutingKey())
		}
	})

	t.Run("routes error and audit categories correctly", func(t *testing.T) {
		errEv := LogEvent{ServiceName: "payment-service", Level: "error", Message: "gateway timeout"}
		if err := errEv.Normalize("local"); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if errEv.Category != CategoryError || errEv.RoutingKey() != RoutingKeyError {
			t.Fatalf("expected error routing, got category=%s rk=%s", errEv.Category, errEv.RoutingKey())
		}

		auditEv := LogEvent{ServiceName: "order-service", Level: "INFO", Category: CategoryAudit, Message: "order confirmed"}
		if err := auditEv.Normalize("local"); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if auditEv.RoutingKey() != RoutingKeyAudit {
			t.Fatalf("expected audit routing key, got %s", auditEv.RoutingKey())
		}
	})

	t.Run("rejects invalid inputs", func(t *testing.T) {
		cases := []LogEvent{
			{Message: "missing service"},
			{ServiceName: "order-service"},
			{ServiceName: "order-service", Message: "bad uuid", EventID: "not-a-uuid"},
			{ServiceName: "order-service", Message: "bad level", Level: "VERBOSE"},
		}
		for i, tc := range cases {
			if err := tc.Normalize("local"); err == nil {
				t.Fatalf("case %d: expected error, got nil", i)
			}
		}
	})
}
