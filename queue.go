package openqueue

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"math"
	"math/big"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

var (
	ErrQueueClosed   = errors.New("openqueue: broker is closed")
	ErrDuplicateJob  = errors.New("openqueue: idempotency key already committed")
	ErrInvalidLease  = errors.New("openqueue: lease expired or owned by another worker")
)

type JobState string

const (
	StatePending    JobState = "PENDING"
	StateInFlight   JobState = "IN_FLIGHT"
	StateSucceeded  JobState = "SUCCEEDED"
	StateDeadLetter JobState = "DEAD_LETTER"
)

// Job represents an isolated unit of asynchronous work with visibility-lease metadata.
type Job struct {
	ID             string
	IdempotencyKey string
	Topic          string
	Payload        []byte
	State          JobState
	Attempts       int
	MaxAttempts    int
	NextVisibleAt  time.Time
	LeaseOwner     string
	LastError      string
	CreatedAt      time.Time
}

// Config controls worker concurrency, retry backoff bounds, and lease duration.
type Config struct {
	Workers           int
	DefaultMaxRetries int
	LeaseTimeout      time.Duration
	BaseBackoff       time.Duration
	MaxBackoff        time.Duration
}

func DefaultConfig() Config {
	return Config{
		Workers:           8,
		DefaultMaxRetries: 4,
		LeaseTimeout:      2 * time.Second,
		BaseBackoff:       15 * time.Millisecond,
		MaxBackoff:        250 * time.Millisecond,
	}
}

type HandlerFunc func(ctx context.Context, job Job) error

type MetricsSnapshot struct {
	Enqueued      uint64  `json:"enqueued"`
	Processed     uint64  `json:"processed"`
	Retried       uint64  `json:"retried"`
	DeadLettered  uint64  `json:"dead_lettered"`
	Deduplicated  uint64  `json:"deduplicated"`
	P50LatencyMs  float64 `json:"p50_latency_ms"`
	P95LatencyMs  float64 `json:"p95_latency_ms"`
	P99LatencyMs  float64 `json:"p99_latency_ms"`
}

// Broker manages thread-safe job scheduling, lease expiration recovery, and DLQ routing.
type Broker struct {
	cfg      Config
	mu       sync.Mutex
	jobs     map[string]*Job
	dedupIdx map[string]string
	dlq      []Job
	handlers map[string]HandlerFunc
	latMu    sync.Mutex
	latUs    []int64
	closed   bool

	enqueued     atomic.Uint64
	processed    atomic.Uint64
	retried      atomic.Uint64
	deadLettered atomic.Uint64
	deduplicated atomic.Uint64
}

func NewBroker(cfg Config) *Broker {
	if cfg.Workers <= 0 {
		cfg.Workers = 4
	}
	if cfg.DefaultMaxRetries <= 0 {
		cfg.DefaultMaxRetries = 3
	}
	if cfg.LeaseTimeout <= 0 {
		cfg.LeaseTimeout = 2 * time.Second
	}
	if cfg.BaseBackoff <= 0 {
		cfg.BaseBackoff = 10 * time.Millisecond
	}
	if cfg.MaxBackoff < cfg.BaseBackoff {
		cfg.MaxBackoff = cfg.BaseBackoff * 10
	}
	return &Broker{
		cfg:      cfg,
		jobs:     make(map[string]*Job),
		dedupIdx: make(map[string]string),
		handlers: make(map[string]HandlerFunc),
	}
}

func (b *Broker) RegisterHandler(topic string, fn HandlerFunc) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.handlers[topic] = fn
}

// Enqueue publishes a job with optional idempotency deduplication for exactly-once effect semantics.
func (b *Broker) Enqueue(topic, idempotencyKey string, payload []byte) (string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.closed {
		return "", ErrQueueClosed
	}
	if idempotencyKey != "" {
		if existingID, exists := b.dedupIdx[idempotencyKey]; exists {
			b.deduplicated.Add(1)
			return existingID, ErrDuplicateJob
		}
	}

	id := newRandomID()
	now := time.Now()
	cp := append([]byte(nil), payload...)
	job := &Job{
		ID:             id,
		IdempotencyKey: idempotencyKey,
		Topic:          topic,
		Payload:        cp,
		State:          StatePending,
		MaxAttempts:    b.cfg.DefaultMaxRetries,
		NextVisibleAt:  now,
		CreatedAt:      now,
	}
	b.jobs[id] = job
	if idempotencyKey != "" {
		b.dedupIdx[idempotencyKey] = id
	}
	b.enqueued.Add(1)
	return id, nil
}

// claimNext acquires a visibility-timeout lease on the earliest eligible pending or expired-lease job.
func (b *Broker) claimNext(workerID string, now time.Time) (*Job, HandlerFunc) {
	b.mu.Lock()
	defer b.mu.Unlock()

	var selected *Job
	for _, j := range b.jobs {
		eligiblePending := j.State == StatePending && !now.Before(j.NextVisibleAt)
		expiredLease := j.State == StateInFlight && !now.Before(j.NextVisibleAt)
		if !eligiblePending && !expiredLease {
			continue
		}
		if selected == nil || j.NextVisibleAt.Before(selected.NextVisibleAt) {
			selected = j
		}
	}
	if selected == nil {
		return nil, nil
	}

	selected.State = StateInFlight
	selected.Attempts++
	selected.LeaseOwner = workerID
	selected.NextVisibleAt = now.Add(b.cfg.LeaseTimeout)

	snapshot := *selected
	fn := b.handlers[selected.Topic]
	return &snapshot, fn
}

func (b *Broker) ack(jobID, workerID string, execDur time.Duration) error {
	b.mu.Lock()
	j, ok := b.jobs[jobID]
	if !ok || j.LeaseOwner != workerID || j.State != StateInFlight {
		b.mu.Unlock()
		return ErrInvalidLease
	}
	j.State = StateSucceeded
	delete(b.jobs, jobID)
	b.mu.Unlock()

	b.processed.Add(1)
	b.latMu.Lock()
	b.latUs = append(b.latUs, execDur.Microseconds())
	b.latMu.Unlock()
	return nil
}

func (b *Broker) nack(jobID, workerID string, cause error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	j, ok := b.jobs[jobID]
	if !ok || j.LeaseOwner != workerID {
		return
	}
	j.LastError = cause.Error()
	if j.Attempts >= j.MaxAttempts {
		j.State = StateDeadLetter
		b.dlq = append(b.dlq, *j)
		delete(b.jobs, jobID)
		b.deadLettered.Add(1)
		return
	}

	j.State = StatePending
	j.LeaseOwner = ""
	j.NextVisibleAt = time.Now().Add(b.fullJitterBackoff(j.Attempts))
	b.retried.Add(1)
}

// fullJitterBackoff implements AWS-style exponential backoff with full random jitter.
func (b *Broker) fullJitterBackoff(attempt int) time.Duration {
	mult := math.Pow(2, float64(attempt-1))
	capNs := float64(b.cfg.MaxBackoff.Nanoseconds())
	rawNs := math.Min(capNs, float64(b.cfg.BaseBackoff.Nanoseconds())*mult)
	maxBig := big.NewInt(int64(math.Max(1, rawNs)))
	n, err := rand.Int(rand.Reader, maxBig)
	if err != nil {
		return b.cfg.BaseBackoff
	}
	return time.Duration(n.Int64())
}

// RunPool starts the concurrent worker pool until ctx is canceled.
func (b *Broker) RunPool(ctx context.Context) {
	var wg sync.WaitGroup
	for i := 0; i < b.cfg.Workers; i++ {
		wg.Add(1)
		workerID := "worker-" + string(rune('A'+i))
		go func(wid string) {
			defer wg.Done()
			ticker := time.NewTicker(2 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				default:
				}
				job, handler := b.claimNext(wid, time.Now())
				if job == nil {
					select {
					case <-ctx.Done():
						return
					case <-ticker.C:
						continue
					}
				}
				if handler == nil {
					b.nack(job.ID, wid, errors.New("unregistered topic handler"))
					continue
				}
				start := time.Now()
				if err := handler(ctx, *job); err != nil {
					b.nack(job.ID, wid, err)
				} else {
					_ = b.ack(job.ID, wid, time.Since(start))
				}
			}
		}(workerID)
	}
	wg.Wait()
}

func (b *Broker) DeadLetters() []Job {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]Job, len(b.dlq))
	copy(out, b.dlq)
	return out
}

func (b *Broker) Snapshot() MetricsSnapshot {
	b.latMu.Lock()
	samples := make([]int64, len(b.latUs))
	copy(samples, b.latUs)
	b.latMu.Unlock()

	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	pct := func(q float64) float64 {
		if len(samples) == 0 {
			return 0
		}
		idx := int(math.Ceil(q*float64(len(samples)))) - 1
		if idx < 0 {
			idx = 0
		}
		if idx >= len(samples) {
			idx = len(samples) - 1
		}
		return float64(samples[idx]) / 1000.0
	}

	return MetricsSnapshot{
		Enqueued:     b.enqueued.Load(),
		Processed:    b.processed.Load(),
		Retried:      b.retried.Load(),
		DeadLettered: b.deadLettered.Load(),
		Deduplicated: b.deduplicated.Load(),
		P50LatencyMs: pct(0.50),
		P95LatencyMs: pct(0.95),
		P99LatencyMs: pct(0.99),
	}
}

func newRandomID() string {
	buf := make([]byte, 8)
	_, _ = rand.Read(buf)
	return "job_" + hex.EncodeToString(buf)
}
