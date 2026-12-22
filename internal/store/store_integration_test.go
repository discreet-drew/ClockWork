package store_test

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"clockwork/internal/job"
	"clockwork/internal/store"
)

func openTestStore(t *testing.T) *store.Store {
	t.Helper()

	dsn := os.Getenv("CLOCKWORK_TEST_DATABASE_URL")

	if dsn == "" {
		t.Skip("CLOCKWORK_TEST_DATABASE_URL not configured")
	}

	s, err := store.Open(dsn)
	if err != nil {
		t.Fatalf("failed to connect to test database: %v", err)
	}

	t.Cleanup(func() {
		s.Close()
	})

	return s
}

func TestEnqueueClaimAndAck(t *testing.T) {
	s := openTestStore(t)

	ctx := context.Background()

	j := job.New(
		"test",
		json.RawMessage(`{"message":"integration test"}`),
		job.WithMaxAttempts(3),
	)

	// Make the job immediately eligible.
	j.RunAt = time.Now().UTC().Add(-time.Second)

	id, err := s.Enqueue(ctx, j)
	if err != nil {
		t.Fatalf("enqueue failed: %v", err)
	}

	t.Cleanup(func() {
		_, _ = s.DB().ExecContext(
			context.Background(),
			"DELETE FROM jobs WHERE id = $1",
			id,
		)
	})

	// Worker claims the job.
	claimed, err := s.Claim(
		ctx,
		"test-worker",
		30*time.Second,
	)

	if err != nil {
		t.Fatalf("claim failed: %v", err)
	}

	if claimed == nil {
		t.Fatal("expected a job to be claimed")
	}

	if claimed.ID != id {
		t.Fatalf("claimed wrong job: got %s, want %s",
			claimed.ID, id)
	}

	if claimed.Status != job.StatusLeased {
		t.Fatalf("expected LEASED, got %s", claimed.Status)
	}

	// Mark the job as running.
	err = s.MarkRunning(ctx, id, "test-worker")
	if err != nil {
		t.Fatalf("mark running failed: %v", err)
	}

	// Acknowledge successful execution.
	err = s.Ack(ctx, id, "test-worker")
	if err != nil {
		t.Fatalf("ack failed: %v", err)
	}

	// Verify the database state.
	var status string

	err = s.DB().QueryRowContext(
		ctx,
		"SELECT status FROM jobs WHERE id = $1",
		id,
	).Scan(&status)

	if err != nil {
		t.Fatalf("failed to retrieve job status: %v", err)
	}

	if status != string(job.StatusSuccess) {
		t.Errorf("expected SUCCESS, got %s", status)
	}
}

func TestEnqueueIdempotency(t *testing.T) {
	s := openTestStore(t)

	ctx := context.Background()

	j := job.New(
		"test",
		json.RawMessage(`{"message":"deduplication test"}`),
		job.WithIdempotencyKey("clockwork-integration-idempotency"),
	)

	id1, err := s.Enqueue(ctx, j)
	if err != nil {
		t.Fatalf("first enqueue failed: %v", err)
	}

	t.Cleanup(func() {
		_, _ = s.DB().ExecContext(
			context.Background(),
			"DELETE FROM jobs WHERE id = $1",
			id1,
		)
	})

	j2 := job.New(
		"test",
		json.RawMessage(`{"message":"duplicate"}`),
		job.WithIdempotencyKey("clockwork-integration-idempotency"),
	)

	id2, err := s.Enqueue(ctx, j2)
	if err != nil {
		t.Fatalf("second enqueue failed: %v", err)
	}

	if id1 != id2 {
		t.Errorf("expected the same job ID, got %s and %s", id1, id2)
	}
}
