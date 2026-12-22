package job

import (
	"testing"
	"time"
)

func TestCanTransition(t *testing.T) {
	tests := []struct {
		name string
		from Status
		to   Status
		want bool
	}{
		{"created to queued", StatusCreated, StatusQueued, true},
		{"queued to leased", StatusQueued, StatusLeased, true},
		{"leased to running", StatusLeased, StatusRunning, true},
		{"running to success", StatusRunning, StatusSuccess, true},
		{"running to failed", StatusRunning, StatusFailed, true},
		{"failed to retry", StatusFailed, StatusRetry, true},
		{"failed to dead", StatusFailed, StatusDead, true},

		{"created to success", StatusCreated, StatusSuccess, false},
		{"queued to success", StatusQueued, StatusSuccess, false},
		{"success to running", StatusSuccess, StatusRunning, false},
		{"dead to queued", StatusDead, StatusQueued, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := CanTransition(tt.from, tt.to)

			if got != tt.want {
				t.Errorf(
					"CanTransition(%s, %s) = %v; want %v",
					tt.from, tt.to, got, tt.want,
				)
			}
		})
	}
}

func TestMarkFailedRetry(t *testing.T) {
	j := &Job{
		Status:      StatusRunning,
		Attempts:    0,
		MaxAttempts: 3,
	}

	before := time.Now()

	err := j.MarkFailed("temporary failure", func(attempt int) time.Duration {
		return 2 * time.Second
	})

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if j.Status != StatusRetry {
		t.Errorf("expected RETRY, got %s", j.Status)
	}

	if j.Attempts != 1 {
		t.Errorf("expected 1 attempt, got %d", j.Attempts)
	}

	if j.LastError == nil || *j.LastError != "temporary failure" {
		t.Errorf("last error was not recorded correctly")
	}

	expected := before.Add(2 * time.Second)

	if j.RunAt.Before(expected) {
		t.Errorf("retry time is earlier than expected")
	}
}

func TestMarkFailedDead(t *testing.T) {
	j := &Job{
		Status:      StatusRunning,
		Attempts:    2,
		MaxAttempts: 3,
	}

	err := j.MarkFailed("permanent failure", func(attempt int) time.Duration {
		return time.Second
	})

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if j.Status != StatusDead {
		t.Errorf("expected DEAD, got %s", j.Status)
	}

	if j.Attempts != 3 {
		t.Errorf("expected 3 attempts, got %d", j.Attempts)
	}
}

func TestMarkFailedInvalidTransition(t *testing.T) {
	j := &Job{
		Status:      StatusQueued,
		Attempts:    0,
		MaxAttempts: 3,
	}

	err := j.MarkFailed("failure", func(attempt int) time.Duration {
		return time.Second
	})

	if err == nil {
		t.Fatal("expected an error for invalid transition")
	}

	if j.Status != StatusQueued {
		t.Errorf("status changed unexpectedly: %s", j.Status)
	}

	if j.Attempts != 0 {
		t.Errorf("attempt count changed unexpectedly: %d", j.Attempts)
	}
}
