package store

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"
)

// Ctrl-C while Postgres is down must stop the startup wait at once.
func TestOpenWaitStopsOnCancel(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := OpenWait(ctx, "postgres://x@127.0.0.1:1/x?sslmode=disable", 1, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v", err)
	}
	if d := time.Since(start); d > time.Second {
		t.Fatalf("returned after %v", d)
	}
}
