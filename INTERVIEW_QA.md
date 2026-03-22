# Interview Q&A: Distributed Job Scheduler

A comprehensive guide to answering questions about this project. Know these cold.

---

## 1. Idempotency Key Design

### Q: Why is the idempotency key `jobId + scheduledRunAt` and not just `jobId`?

**A:** Because a single job can run multiple times. For **CRON** jobs, the same job runs on each schedule (e.g., every minute). For **ONE_TIME** jobs with retries, we might republish the same job after a failure. If we used only `jobId`, the second run would be treated as a duplicate and skipped.

The idempotency key must uniquely identify a **specific execution**, not the job itself. `jobId + scheduledRunAt` (or `nextRunAt.toEpochMilli()`) identifies "this job, at this scheduled time." Same logical run = same key = skip on redelivery. Different run = different key = execute.

**Code reference:** `JobService.buildJobCreatedEvent()` — `executionId = job.getId() + "_" + job.getNextRunAt().toEpochMilli()`

---

### Q: What if Kafka redelivers the same message twice?

**A:** The worker checks `jobExecutionRepository.existsByExecutionId(executionId)` before processing. If the execution record already exists (from the first delivery), we skip and acknowledge. No double execution. This gives **exactly-once semantics** at the application level despite Kafka's at-least-once delivery.

**Code reference:** `JobWorker.processJob()` — lines 91–95

---

## 2. Redis Lock: TTL vs Renewal

### Q: Why use a TTL on the Redis lock? What happens if the job runs longer than the TTL?

**A:** The TTL (60 seconds by default) prevents deadlocks: if a worker crashes after acquiring the lock but before releasing it, the lock expires automatically so other workers can proceed.

**Problem:** If a job runs longer than the TTL (e.g., 2 minutes), the lock expires while the job is still running. Another worker could acquire the lock and start the same job, leading to duplicate execution.

**Solution:** Lock renewal. The worker should call `renewLock(jobId, workerId, ttlSeconds)` periodically (e.g., every 10 seconds) while the job runs. This extends the TTL as long as the lock holder is still active. If the worker crashes, it stops renewing, and the lock expires.

**Code reference:** `RedisLockService.renewLock()` — implemented but not wired into long-running jobs in the current flow; the simulated `JobExecutor` only sleeps 1 second.

---

### Q: Why use a Lua script for releasing the lock?

**A:** To ensure only the lock holder can release it. The script atomically checks that the current value matches the worker’s ID before deleting. Without it:
- Worker A holds the lock
- Lock expires, Worker B acquires it
- Worker A (delayed) calls `releaseLock()` — without the Lua check, Worker A could delete the key and release Worker B’s lock

The Lua script: `if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end`

**Code reference:** `RedisLockService.releaseLock()` — `RELEASE_LOCK_SCRIPT`

---

## 3. Kafka: At-Least-Once vs Exactly-Once

### Q: What delivery semantics does Kafka provide? How do we achieve exactly-once?

**A:** Kafka provides **at-least-once** delivery by default: a message can be redelivered if the consumer crashes before committing the offset. Kafka does not guarantee exactly-once by itself.

We achieve **exactly-once** at the application level with an **idempotency layer**:
1. Each message has a unique `executionId` (idempotency key).
2. Before executing, we check if `execution_id` already exists in `job_executions`.
3. If it exists → skip, acknowledge. If not → execute, insert row, acknowledge.

Even if the same message is delivered multiple times, we execute only once.

---

### Q: Why manual Kafka acknowledgment instead of auto-commit?

**A:** With **auto-commit**, offsets are committed periodically (e.g., every 5 seconds) or after a batch. If the consumer processes a message, then crashes before the next commit, the message is effectively uncommitted and will be redelivered. That’s fine. But if we commit **before** processing completes, and the consumer crashes mid-execution, we lose the message (no redelivery) and the job may never complete.

With **manual ack**, we only call `ack.acknowledge()` **after** successful processing. If we crash before that, the offset is not committed, Kafka redelivers, and we can retry. This ensures we don’t lose messages and aligns with at-least-once semantics.

**Code reference:** `KafkaConfig` — `AckMode.MANUAL_IMMEDIATE`; `JobWorker.consume()` — `ack.acknowledge()` only after `processJob()` succeeds.

---

## 4. Why Kafka Instead of a Simple DB Queue?

### Q: Why not just use a DB table as a queue (e.g., `SELECT * FROM jobs WHERE status='PENDING' FOR UPDATE SKIP LOCKED`)?

**A:**

| Aspect | DB queue | Kafka |
|--------|----------|-------|
| **Scaling** | DB becomes a bottleneck; harder to scale consumers | Multiple consumers in a group; partitions enable parallelism |
| **Decoupling** | Producers and consumers tied to same DB | Loose coupling; consumers can lag, replay |
| **Replay** | Need custom logic to replay failed messages | Native replay by resetting offset |
| **Ordering** | Possible per job with careful design | Key-based partitioning gives per-key order |
| **Durability** | DB handles it | Kafka replicates; configurable |

Kafka fits better for high-throughput, distributed job execution with multiple workers.

---

### Q: Why 3 partitions for `job-events`?

**A:** Partitions allow parallelism: up to 3 consumers in the same group can process messages concurrently. Each partition is ordered; messages with the same key (`jobId`) go to the same partition, preserving order per job. More partitions = more parallelism but more overhead.

---

## 5. Failure Modes & Recovery

### Q: What happens when the poller node crashes mid-operation?

**A:** If the poller crashes after setting a job to `RUNNING` and publishing to Kafka, but before the worker finishes:
- The job remains `RUNNING` in the DB.
- The worker will eventually process the message (or may have already).
- If the worker also crashed, the message is not acknowledged and will be redelivered. Another worker can pick it up.

**Stuck RUNNING:** If the poller sets `RUNNING` and publishes, but the message is lost (e.g., Kafka issue) or no worker ever processes it, the job stays `RUNNING` forever. A **recovery job** could run periodically to find jobs in `RUNNING` for longer than a threshold (e.g., 10 minutes) and reset them to `PENDING` for reprocessing.

---

### Q: What happens when a worker crashes while processing?

**A:**
1. **Before ack:** The offset is not committed. Kafka redelivers the message. Another worker receives it, passes idempotency (no execution record yet if we crashed before inserting), acquires the lock (original worker’s lock may have expired), and executes.
2. **After inserting job_execution, before completion:** Same as above. Idempotency check sees the execution record. We skip (treat as duplicate) and ack. But the job may be half-done. This is a partial failure scenario — the job_execution row exists with `RUNNING`. A recovery job could detect stale `RUNNING` executions and retry.
3. **After ack:** Processing is done. No redelivery.

---

### Q: What is the DLQ for?

**A:** Dead Letter Queue. When a job fails `max_retries` times, we publish it to `job-events-dlq` instead of republishing to `job-events`. The job status is set to `DEAD`. The DLQ holds failed jobs for manual inspection, debugging, or later reprocessing. It prevents infinite retry loops.

**Code reference:** `JobWorker.handleJobFailure()` — when `retry_count >= max_retries`

---

## 6. Retry Strategy

### Q: Why exponential backoff for retries?

**A:** To avoid **thundering herd**: if many jobs fail at once (e.g., downstream service down), retrying immediately would flood the system. Exponential backoff (2s → 4s → 8s) spreads retries over time, giving the failing service time to recover and reducing load spikes.

**Note:** The current implementation republishes immediately; exponential backoff could be added by delaying the republish (e.g., with `@Scheduled` or Kafka’s retry topic delay).

---

### Q: How do retries get a new executionId?

**A:** For retries, we use `executionId + "_retry_" + retryCount` so each attempt has a unique idempotency key. This allows a new execution record and avoids treating the retry as a duplicate of the failed run.

**Code reference:** `JobWorker.handleJobFailure()` — line 185

---

## 7. Caching & Performance

### Q: Why cache jobs in Redis? When do we invalidate?

**A:** `getJob` is read-heavy. Caching reduces DB load. We use Redis with a 300-second TTL. We invalidate on:
- **Cancel** — job state changed
- **Retry** — job state changed
- **Worker completion** — job status/next_run_at updated

**Code reference:** `JobService.getJob()` — `getJobFromCacheOrDb()`; `RedisLockService.cacheJob()`, `invalidateJobCache()`

---

## 8. Saga Pattern (Stretch)

### Q: How could this scheduler orchestrate a saga?

**A:** A saga coordinates multiple steps across services; each step can have a compensating action on failure.

This scheduler could act as the **orchestrator**:
1. Job payload defines saga steps: `[{ "service": "A", "action": "reserve" }, { "service": "B", "action": "charge" }]`
2. Worker executes step 1, updates job state to "step 2 pending"
3. On step 2 failure, worker publishes a compensating job (e.g., "release reservation") or a saga-specific "compensate" job
4. Job state machine tracks: PENDING → STEP1_DONE → STEP2_DONE → SUCCESS, or → COMPENSATING → FAILED

The scheduler provides: durability (DB), retry, DLQ, and distributed execution. The saga logic lives in `JobExecutor` or a dedicated SagaOrchestrator.

---

## 9. Architecture & Design

### Q: Why separate poller and "publish on create"?

**A:** Two entry points:
1. **Create:** Immediate publish — for ONE_TIME jobs or when we want fast first execution.
2. **Poller:** Runs every 5s — for CRON jobs. After each run, the worker sets `nextRunAt` and `PENDING`. The poller finds it when `next_run_at <= now` and publishes again.

We could have only the poller (no publish on create), but that would add delay for ONE_TIME jobs. We could have only publish on create, but CRON jobs need the poller to reschedule.

---

### Q: What is the role of each component?

| Component | Role |
|-----------|------|
| **JobController** | REST API; delegates to JobService |
| **JobService** | Business logic: create, get, list, cancel, retry; validation; DB + Kafka |
| **JobPublisherService** | Publishes JobCreatedEvent to Kafka |
| **JobPollerService** | Finds due PENDING jobs, publishes to Kafka |
| **JobWorker** | Consumes from Kafka; idempotency; lock; execute; update DB |
| **JobExecutor** | Actual job logic (extensible) |
| **RedisLockService** | Distributed lock + job cache |

---

## 10. Scalability & Concurrency

### Q: How many workers can run? How does partitioning affect it?

**A:** Workers are Kafka consumers in group `job-workers`. We can run up to **N workers** where N = number of partitions (3 for `job-events`). Each partition is assigned to one consumer. More partitions = more parallel workers.

---

### Q: Can two workers process the same job?

**A:** No. The Redis lock ensures only one worker holds the lock per job at a time. Key: `job:lock:{jobId}`. If Worker A has it, Worker B’s `acquireLock` fails, and Worker B skips (does not ack; message stays for retry or another consumer).

---

## 11. Database & Schema

### Q: Why `job_executions` separate from `jobs`?

**A:** A job can run many times (CRON, retries). `job_executions` is a one-to-many history: each row is one attempt with its own `execution_id`, status, timestamps, error_message. `jobs` holds the job definition and current state.

---

### Q: Why is `execution_id` unique in `job_executions`?

**A:** It’s the idempotency key. The unique constraint prevents duplicate execution records and allows fast lookup: `existsByExecutionId()`.

---

## 12. Code-Level Questions

### Q: Where is the idempotency key generated?

**A:** `JobService.buildJobCreatedEvent()` — `executionId = job.getId() + "_" + job.getNextRunAt().toEpochMilli()`

---

### Q: Where do we check idempotency before executing?

**A:** `JobWorker.processJob()` — `jobExecutionRepository.existsByExecutionId(executionId)`; if true, skip and return.

---

### Q: What Kafka ack mode do we use?

**A:** `MANUAL_IMMEDIATE` — we acknowledge explicitly after successful processing.

---

### Q: Which topic do we use for normal execution vs dead jobs?

**A:** Normal: `job-events`. Dead (after max retries): `job-events-dlq`.

---

## 13. Quick Cheat Sheet

| Topic | One-liner |
|-------|-----------|
| Idempotency key | `jobId + scheduledRunAt` — one key per logical run |
| Exactly-once | Idempotency check before execute; skip if execution exists |
| Manual ack | Ack only after success; no ack on failure → redelivery |
| Redis lock TTL | Prevents deadlock; renew for long jobs |
| Lua script | Atomic check-and-release; only holder can release |
| DLQ | Holds jobs that exceeded max retries |
| Poller crash | Stuck RUNNING jobs; add timeout-based recovery |
| Partitions | 3 = up to 3 parallel workers |
