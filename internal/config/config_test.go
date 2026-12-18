package config

import (
	"testing"
	"time"
)

func TestConfigHelpers(t *testing.T) {
	t.Setenv("TEST_STR", " hello ")
	t.Setenv("TEST_INT", "42")
	t.Setenv("TEST_INT_BAD", "notanint")
	t.Setenv("TEST_FLOAT", "0.25")
	t.Setenv("TEST_BOOL", "true")
	t.Setenv("TEST_DUR", "250ms")

	if got := String("TEST_STR", "fallback"); got != "hello" {
		t.Fatalf("expected hello, got %q", got)
	}
	if got := String("TEST_MISSING", "fallback"); got != "fallback" {
		t.Fatalf("expected fallback, got %q", got)
	}
	if _, err := MustString("TEST_MISSING"); err == nil {
		t.Fatalf("expected error for missing required var")
	}
	if got := Int("TEST_INT", 1); got != 42 {
		t.Fatalf("expected 42, got %d", got)
	}
	if got := Int("TEST_INT_BAD", 9); got != 9 {
		t.Fatalf("expected fallback 9, got %d", got)
	}
	if got := Float64("TEST_FLOAT", 1.0); got != 0.25 {
		t.Fatalf("expected 0.25, got %v", got)
	}
	if got := Bool("TEST_BOOL", false); !got {
		t.Fatalf("expected true")
	}
	if got := Duration("TEST_DUR", time.Second); got != 250*time.Millisecond {
		t.Fatalf("expected 250ms, got %v", got)
	}
}
