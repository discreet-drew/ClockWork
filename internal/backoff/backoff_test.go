package backoff

import (
	"testing"
	"time"
)

func TestExponentialBackoff(t *testing.T) {
	base := time.Second
	max := 8 * time.Second

	backoffFn := Exponential(base, max)

	tests := []struct {
		attempt int
		min     time.Duration
		max     time.Duration
	}{
		{1, 800 * time.Millisecond, 1200 * time.Millisecond},
		{2, 1600 * time.Millisecond, 2400 * time.Millisecond},
		{3, 3200 * time.Millisecond, 4800 * time.Millisecond},
		{4, 6400 * time.Millisecond, 9600 * time.Millisecond},
	}

	for _, tt := range tests {
		t.Run("attempt", func(t *testing.T) {
			got := backoffFn(tt.attempt)

			if got < tt.min || got > tt.max {
				t.Errorf(
					"attempt %d: got %v; expected between %v and %v",
					tt.attempt, got, tt.min, tt.max,
				)
			}
		})
	}
}

func TestExponentialBackoffMinimumAttempt(t *testing.T) {
	backoffFn := Exponential(time.Second, 8*time.Second)

	got := backoffFn(0)

	min := 800 * time.Millisecond
	max := 1200 * time.Millisecond

	if got < min || got > max {
		t.Errorf("expected delay between %v and %v, got %v",
			min, max, got)
	}
}
