# OpenQueue — Lightweight Distributed Job-Queue Engine in Go

**Author:** Kelcie McGee  
**Language & Runtime:** Go 1.26+ (Zero third-party runtime dependencies)

## Overview

`openqueue` is an embeddable, concurrency-safe background job broker and worker-pool library written in Go. Designed around production patterns from high-volume event-driven microservices, it enforces **idempotent job ingestion**, **visibility-timeout worker leases**, **exponential backoff with full random jitter**, and **dead-letter queue (DLQ) isolation** for poison messages, while tracking lock-free atomic counters and $p_{50}/p_{95}/p_{99}$ handler execution latency.

---

## Core Architecture & Delivery Guarantees

1. **Idempotent Producer Deduplication:** Producers attach an `IdempotencyKey` per event; duplicate submissions return the original job ID (`ErrDuplicateJob`) and increment the `deduplicated` telemetry counter rather than double-executing downstream side effects.
2. **Visibility-Timeout Leases:** Workers claim jobs under a bounded `LeaseTimeout`. If a worker crashes or stalls past its lease deadline without calling `ack`, the job automatically becomes eligible for reclamation by healthy workers.
3. **Full-Jitter Exponential Backoff:** Transient handler failures reschedule the job using AWS-style full-jitter backoff to prevent retry thundering herds across downstream databases:
   $$\text{sleep} \sim \mathcal{U}\!\left(0,\; \min\!\left(\text{MaxBackoff},\; \text{BaseBackoff} \cdot 2^{\text{attempt}-1}\right)\right)$$
4. **Dead-Letter Routing (DLQ):** Jobs exceeding `MaxAttempts` transition atomically to `DEAD_LETTER` state with their terminal error trace preserved for operator inspection and replay.

---

## Repository Layout

```text
openqueue/
├── go.mod                          # Go module definition
├── queue.go                        # Broker, lease scheduler, jitter backoff & latency telemetry
├── queue_test.go                   # Concurrency, idempotency, retry & DLQ unit test suite
├── cmd/bench/main.go               # 12-worker throughput & p99 latency benchmark runner
└── output/
    └── openqueue_benchmark.json    # Generated benchmark telemetry artifact
```

---

## Quick Start & Verification

```bash
git clone [https://github.com/kelciemcgee/openqueue.git](https://github.com/kelciemcgee/openqueue.git)
cd openqueue

# Run race-detector unit tests
go test -race -v ./...

# Execute the 12-worker benchmark and write output/openqueue_benchmark.json
go run ./cmd/bench
```
