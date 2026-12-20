package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/kelciemcgee/openqueue"
)

func main() {
	cfg := openqueue.DefaultConfig()
	cfg.Workers = 12
	cfg.DefaultMaxRetries = 3
	cfg.BaseBackoff = 3 * time.Millisecond
	cfg.MaxBackoff = 12 * time.Millisecond

	broker := openqueue.NewBroker(cfg)
	broker.RegisterHandler("payments.webhook", func(ctx context.Context, job openqueue.Job) error {
		if len(job.Payload) > 0 && job.Payload[0] == 'F' && job.Attempts == 1 {
			return errors.New("simulated 503 upstream gateway retry")
		}
		if len(job.Payload) > 0 && job.Payload[0] == 'X' {
			return errors.New("unrecoverable payload signature mismatch")
		}
		time.Sleep(350 * time.Microsecond)
		return nil
	})

	total := 600
	for i := 0; i < total; i++ {
		key := fmt.Sprintf("evt-%04d", i)
		payload := []byte("OK-event")
		if i%25 == 0 {
			payload = []byte("FLAKY-event")
		} else if i%150 == 0 {
			payload = []byte("X-poison-event")
		}
		_, _ = broker.Enqueue("payments.webhook", key, payload)
	}
	// Replay 20 duplicate events to verify idempotency suppression
	for i := 0; i < 20; i++ {
		_, _ = broker.Enqueue("payments.webhook", fmt.Sprintf("evt-%04d", i), []byte("OK-event"))
	}

	ctx, cancel := context.WithTimeout(context.Background(), 900*time.Millisecond)
	defer cancel()
	start := time.Now()
	broker.RunPool(ctx)
	elapsed := time.Since(start)

	snap := broker.Snapshot()
	report := map[string]any{
		"benchmark_duration_ms": elapsed.Milliseconds(),
		"workers":               cfg.Workers,
		"metrics":               snap,
	}

	_ = os.MkdirAll("output", 0o755)
	raw, _ := json.MarshalIndent(report, "", "  ")
	_ = os.WriteFile(filepath.Join("output", "openqueue_benchmark.json"), raw, 0o644)
	fmt.Println(string(raw))
}
