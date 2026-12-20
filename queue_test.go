package openqueue

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func TestIdempotencyRetriesAndDLQ(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Workers = 6
	cfg.DefaultMaxRetries = 3
	cfg.BaseBackoff = 4 * time.Millisecond
	cfg.MaxBackoff = 15 * time.Millisecond

	broker := NewBroker(cfg)

	var flakyCalls atomic.Int32
	broker.RegisterHandler("orders.fulfill", func(ctx context.Context, job Job) error {
		if string(job.Payload) == "poison-pill" {
			return errors.New("permanent downstream schema failure")
		}
		if string(job.Payload) == "transient-blip" && flakyCalls.Add(1) < 2 {
			return errors.New("temporary socket timeout")
		}
		return nil
	})

	if _, err := broker.Enqueue("orders.fulfill", "idem-001", []byte("standard-order")); err != nil {
		t.Fatalf("unexpected enqueue error: %v", err)
	}
	if _, err := broker.Enqueue("orders.fulfill", "idem-001", []byte("standard-order")); !errors.Is(err, ErrDuplicateJob) {
		t.Fatalf("expected ErrDuplicateJob, got %v", err)
	}
	_, _ = broker.Enqueue("orders.fulfill", "idem-002", []byte("transient-blip"))
	_, _ = broker.Enqueue("orders.fulfill", "idem-003", []byte("poison-pill"))

	ctx, cancel := context.WithTimeout(context.Background(), 350*time.Millisecond)
	defer cancel()
	broker.RunPool(ctx)

	snap := broker.Snapshot()
	if snap.Processed != 2 {
		t.Fatalf("expected 2 processed jobs, got %d", snap.Processed)
	}
	if snap.Deduplicated != 1 {
		t.Fatalf("expected 1 deduplicated job, got %d", snap.Deduplicated)
	}
	if snap.DeadLettered != 1 || len(broker.DeadLetters()) != 1 {
		t.Fatalf("expected 1 dead-lettered job, got %d", snap.DeadLettered)
	}
}
