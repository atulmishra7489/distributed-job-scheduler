# Step-by-Step Flow: What Happens When You Create a Job

This document traces the complete flow from `POST /api/v1/jobs` to job execution, with code references.

---

## Overview: Two Entry Points

There are **two ways** a job gets published to Kafka and executed:

| Entry Point | When | Who publishes |
|-------------|------|---------------|
| **1. Create job (POST)** | Immediately on API call | `JobService.createJob()` |
| **2. Poller** | Every 5 seconds, for due jobs | `JobPollerService.pollDueJobs()` |

Below we trace **Path A** (create job) in full, then **Path B** (poller), then **Path C** (worker consumes and executes).

---

## Path A: Create Job (POST /api/v1/jobs)

### Step 1: HTTP Request hits Controller

**File:** `JobController.java`  
**Lines:** 38-44

```
POST /api/v1/jobs
Body: { "name": "my-job", "jobType": "ONE_TIME", "delaySeconds": 5, ... }
```

1. Spring MVC receives the request
2. `@Valid` validates the request body against `CreateJobRequest` (e.g. `@NotBlank`, `@NotNull`)
3. Controller calls `jobService.createJob(request)`

---

### Step 2: JobService.createJob() — validate, build, persist

**File:** `JobService.java`  
**Lines:** 56-87

| Step | Action | Code Reference |
|------|--------|----------------|
| 2a | Validate request | `validateCreateRequest(request)` (lines 59, 194-208) |
| | CRON: requires valid `cronExpression` | `CronExpression.isValidExpression()` |
| | ONE_TIME: requires `delaySeconds >= 0` | |
| 2b | Create `Job` entity | Lines 61-66 |
| | Set name, description, jobType, maxRetries, status=PENDING | |
| 2c | Serialize payload to JSON | `serializePayload()` (lines 67, 211-222) |
| 2d | Compute `nextRunAt` | Lines 70-77 |
| | CRON: `CronExpression.parse(cron).next(now)` | `computeNextCronRun()` |
| | ONE_TIME: `Instant.now().plusSeconds(delaySeconds)` | |
| 2e | Save to PostgreSQL | `jobRepository.save(job)` (line 79) |
| | Table: `jobs` | Flyway: `V1__create_jobs_table.sql` |
| 2f | Build `JobCreatedEvent` | `buildJobCreatedEvent(job)` (lines 83-84, 235-245) |
| | executionId = `jobId + "_" + nextRunAt.toEpochMilli()` (idempotency key) | |
| 2g | Publish to Kafka | `jobPublisherService.publishJobEvent(event)` (line 84) |
| 2h | Return `JobResponse` | `JobResponse.from(job)` (line 86) |

**Important:** On create, the job is **published to Kafka immediately**. A worker can pick it up right away (see Path C).

---

### Step 3: JobPublisherService.publishJobEvent()

**File:** `JobPublisherService.java`  
**Lines:** 31-45

1. Key = `jobId` (ensures ordering per job in Kafka partition)
2. Value = `JobCreatedEvent` (JSON-serialized)
3. Topic = `job-events` (3 partitions)
4. `kafkaTemplate.send()` — async; `whenComplete` logs success/failure

**Reference:** `KafkaConfig.java` — `JOB_EVENTS_TOPIC`, producer config

---

## Path B: Poller (Alternative Way Jobs Get Published)

**File:** `JobPollerService.java`  
**Lines:** 39-58

**When:** Every 5 seconds (`@Scheduled(fixedDelayString = "${scheduler.poll-interval-ms:5000}")`)

| Step | Action | Code Reference |
|------|--------|----------------|
| 1 | Query DB: `status = PENDING` AND `next_run_at <= NOW()` | `jobRepository.findByStatusAndNextRunAtBefore()` (line 42) |
| 2 | For each due job | Loop (line 45) |
| 3 | Build `JobCreatedEvent` | `jobService.buildJobCreatedEvent(job)` (line 47) |
| 4 | Set job status to RUNNING | `job.setStatus(RUNNING)`, `jobRepository.save()` (lines 48-49) |
| 5 | Publish to Kafka | `jobPublisherService.publishJobEvent(event)` (line 50) |
| 6 | On error: revert status to PENDING | Lines 53-55 |

**Use case:** CRON jobs. After the worker runs a CRON job, it sets `nextRunAt` and `status=PENDING`. The poller later finds it when `next_run_at <= now` and publishes again.

---

## Path C: Worker Consumes and Executes (Core Execution Flow)

**File:** `JobWorker.java`  
**Lines:** 54-143

The worker listens on `job-events` with consumer group `job-workers`. It processes messages from **both** Path A (create) and Path B (poller).

### Step 1: consume() — Kafka listener

**Lines:** 54-75

1. `@KafkaListener` receives `JobCreatedEvent`
2. If topic ends with `-dlq`: acknowledge and skip (lines 60-65)
3. Call `processJob(event)` (line 68)
4. On success: `ack.acknowledge()` — Kafka offset committed (line 69)
5. On exception: rethrow — **no ack**, message will be redelivered (lines 71-74)

---

### Step 2: processJob() — execution pipeline

**Lines:** 79-143

| Step | Action | Code Reference |
|------|--------|----------------|
| **2a** | **Job exists?** | `jobRepository.findById(jobId).isEmpty()` (line 86) |
| | If not found → skip, return (job may have been deleted) | Lines 86-89 |
| **2b** | **Idempotency check** | `jobExecutionRepository.existsByExecutionId(executionId)` (line 92) |
| | If execution_id already exists → skip (prevents duplicate execution) | Lines 91-95 |
| **2c** | **Acquire Redis lock** | `redisLockService.acquireLock(jobId, workerId, ttl)` (lines 97-101) |
| | Key: `job:lock:{jobId}`, Value: `workerId` | `RedisLockService.java` |
| | If lock not acquired → another worker has it, skip | Lines 98-101 |
| **2d** | **Update job status to RUNNING** | Lines 104-106 |
| **2e** | **Insert job_execution row** | Lines 108-115 |
| | execution_id (idempotency key), status=RUNNING | Table: `job_executions` |
| **2f** | **Execute the job** | `jobExecutor.execute(name, payload)` (line 117) |
| | Simulates work with `Thread.sleep(1000)` | `JobExecutor.java` |
| **2g** | **On success:** | Lines 119-134 |
| | Update execution: status=SUCCESS, completed_at | |
| | Update job: last_run_at | |
| | CRON: compute next_run_at, status=PENDING (for next poll) | |
| | ONE_TIME: status=SUCCESS (done) | |
| | Invalidate Redis job cache | |
| **2h** | **On failure:** | Lines 135-138 |
| | Call `handleJobFailure()` | |
| **2i** | **Finally:** | Lines 139-141 |
| | Release Redis lock | `redisLockService.releaseLock()` |

---

### Step 3: handleJobFailure() — retry or DLQ

**File:** `JobWorker.java`  
**Lines:** 149-189

| Step | Action | Code Reference |
|------|--------|----------------|
| 1 | Update job_execution: status=FAILED, error_message | Lines 160-165 |
| 2 | Increment job.retry_count, set status=FAILED | Lines 167-170 |
| 3 | Invalidate Redis cache | Line 170 |
| 4 | **If retry_count >= max_retries:** | Lines 172-180 |
| | Set job status=DEAD | |
| | Publish to `job-events-dlq` | `jobPublisherService.publishToDlq()` |
| 5 | **Else:** | Lines 181-188 |
| | Republish to `job-events` with new executionId | `executionId + "_retry_" + retryCount` |
| | Worker will consume retry and try again | |

---

## End-to-End Sequence Diagram (Create → Execute)

```
Client          JobController     JobService          JobRepository    JobPublisherService   Kafka      JobWorker      RedisLockService   JobExecutor
  |                    |               |                      |                    |                   |               |                   |                |
  | POST /jobs         |               |                      |                    |                   |               |                   |                |
  |------------------->|               |                      |                    |                   |               |                   |                |
  |                    | createJob()   |                      |                    |                   |               |                   |                |
  |                    |-------------->|                      |                    |                   |               |                   |                |
  |                    |               | validate             |                    |                   |               |                   |                |
  |                    |               | save(job)            |                    |                   |               |                   |                |
  |                    |               |--------------------->|                    |                   |               |                   |                |
  |                    |               |                      |                    |                   |               |                   |                |
  |                    |               | publishJobEvent()    |                    |                   |               |                   |                |
  |                    |               |------------------------------------------>|                   |               |                   |                |
  |                    |               |                      |                    | send(job-events)  |               |                   |                |
  |                    |               |                      |                    |----------------->|               |                   |                |
  |                    |               |                      |                    |                   |               |                   |                |
  | 201 Created        |               |                      |                    |                   |  consume       |                   |                |
  |<-------------------|               |                      |                    |                   |<---------------|                   |                |
  |                    |               |                      |                    |                   | processJob()   |                   |                |
  |                    |               |                      |                    |                   |--------------->|                   |                |
  |                    |               |                      |                    |                   |  idempotency?  |                   |                |
  |                    |               |                      |                    |                   |  acquireLock   |                   |                |
  |                    |               |                      |                    |                   |----------------------------------------->|                |
  |                    |               |                      |                    |                   |  execute()     |                   |                |
  |                    |               |                      |                    |                   |---------------------------------------------------->|                |
  |                    |               |                      |                    |                   |  releaseLock   |                   |                |
  |                    |               |                      |                    |                   |----------------------------------------->|                |
  |                    |               |                      |                    |                   |  ack           |                   |                |
```

---

## Quick Reference: File → Responsibility

| File | Responsibility |
|------|----------------|
| `JobController.java` | REST API; delegates to JobService |
| `JobService.java` | Create, get, list, cancel, retry; validate; build events; DB + Kafka |
| `JobPublisherService.java` | Send JobCreatedEvent to Kafka (job-events or job-events-dlq) |
| `JobPollerService.java` | Every 5s: find due PENDING jobs, publish to Kafka |
| `JobWorker.java` | Consume from Kafka; idempotency; lock; execute; update DB; retry/DLQ |
| `JobExecutor.java` | Actual job logic (simulated: sleep 1s) |
| `RedisLockService.java` | Distributed lock (SETNX); job cache |
| `JobRepository.java` | JPA access to `jobs` table |
| `JobExecutionRepository.java` | JPA access to `job_executions` table |

---

## Note on Create vs Poller

- **Create (POST):** Publishes to Kafka **immediately**. The worker can execute as soon as it gets the message. For ONE_TIME with `delaySeconds`, the current implementation still publishes immediately; the delay is reflected in `next_run_at` but does not block publishing.
- **Poller:** Publishes only when `next_run_at <= now`. Used for CRON jobs (after each run, worker sets next_run_at and PENDING; poller finds it when due) and for any job that was created but not yet published when `next_run_at` is in the future.
