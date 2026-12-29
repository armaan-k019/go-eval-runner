package store

import (
	"testing"
	"time"
)

func TestBackoffBounds(t *testing.T) {
	base, max := 100*time.Millisecond, 2*time.Second
	for attempt := 1; attempt <= 40; attempt++ {
		want := base << (attempt - 1)
		if want <= 0 || want > max {
			want = max
		}
		for i := 0; i < 50; i++ {
			d := Backoff(attempt, base, max)
			if d < want/2 || d > want {
				t.Fatalf("attempt %d: %v outside [%v, %v]", attempt, d, want/2, want)
			}
		}
	}
}

// Attempt numbers arrive over gRPC, so zero and negative values must not panic
// (a negative shift count would take the coordinator down).
func TestBackoffToleratesBadAttempt(t *testing.T) {
	for _, attempt := range []int{0, -3} {
		if d := Backoff(attempt, 100*time.Millisecond, time.Second); d < 50*time.Millisecond || d > 100*time.Millisecond {
			t.Errorf("attempt %d: %v", attempt, d)
		}
	}
}
