# Distributed Job Scheduler

A production-grade **Distributed Job Scheduler** built with Java and Spring Boot. Clients submit jobs via REST APIs; the system schedules them using cron expressions or one-time delays, distributes execution across worker nodes via Apache Kafka, uses Redis for distributed locking to guarantee exactly-once execution, and stores all job state in PostgreSQL.

## Architecture

```
                                    +------------------+
                                    |   REST Client    |
                                    +--------+---------+
                                             |
                                             | POST/GET jobs
                                             v
+------------+    +------------------+    +----------------------+
|  Kafka     |<---|  Job Controller  |--->|  JobService          |
| job-events |    |  (REST API)      |    |  (create/get/list)   |
+------------+    +------------------+    +----------+-----------+
      ^                                            |
      |                                            | publish
      |                      +---------------------+
      |                      |
      v                      v
+------------+    +------------------+    +----------------------+
|  JobWorker |    | JobPollerService |   |  RedisLockService    |
| (Consumer) |    | (Scheduled poll) |   |  (lock + cache)      |
+-----+------+    +------------------+    +----------------------+
      |
      | acquire lock, idempotency check, execute
      v
+------------------+    +----------------------+
|  JobExecutor     |    |  PostgreSQL          |
|  (simulated)     |    |  (jobs, executions)  |
+------------------+    +----------------------+
```

### Flow

1. **Create Job**: Client POSTs to `/api/v1/jobs`. JobService validates input, computes `next_run_at`, persists to DB, publishes `JobCreatedEvent` to Kafka.
2. **Polling**: `JobPollerService` runs every 5s, queries `jobs` where `status=PENDING` and `next_run_at <= NOW`, publishes due jobs to Kafka.
3. **Execution**: `JobWorker` consumes from `job-events`, checks idempotency (skips if `execution_id` exists), acquires Redis lock, inserts `job_executions`, runs `JobExecutor`, updates job/execution status, releases lock.
4. **Retry**: On failure, increment `retry_count`; if below `max_retries`, republish with new `execution_id`; else publish to DLQ and set job `DEAD`.

## Key Engineering Decisions

| Decision | Rationale |
|----------|-----------|
| **Kafka over DB queue** | Horizontal scaling of workers, decoupling producers from consumers, replay capability, partition-based parallelism. |
| **Idempotency key** | `jobId + scheduledRunAt` ensures exactly-once even if Kafka redelivers. Same message = same executionId = skip. |
| **Redis SETNX + TTL** | Distributed lock prevents multiple workers from executing the same job. Lua script ensures only lock holder can release. |
| **Lock renewal** | Jobs may run longer than TTL; renewal every 10s prevents premature expiry. |
| **Exponential backoff** | Retries use 2s → 4s → 8s (max 30s) to avoid thundering herd on transient failures. |
| **Manual Kafka ack** | Offset committed only after successful processing; ensures at-least-once semantics at Kafka level, exactly-once via idempotency. |

## Prerequisites

- Java 17
- Docker & Docker Compose
- Maven 3.9+ (or use `./mvnw` if Maven wrapper is present)

## Running Locally

### 1. Start infrastructure

```bash
docker-compose up -d postgres redis zookeeper kafka
```

Wait for Kafka to be ready (~30s), then verify:

```bash
docker-compose ps
```

### 2. Run the application

```bash
./mvnw spring-boot:run
# Or: mvn spring-boot:run
```

### 3. Create a job

**One-time job (runs in 10 seconds):**

```bash
curl -X POST http://localhost:8080/api/v1/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "name": "hello-job",
    "description": "Says hello",
    "jobType": "ONE_TIME",
    "delaySeconds": 10,
    "payload": {"message": "Hello World"},
    "maxRetries": 2
  }'
```

**Cron job (runs every minute):**

```bash
curl -X POST http://localhost:8080/api/v1/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "name": "minute-job",
    "jobType": "CRON",
    "cronExpression": "0 * * * * ?",
    "payload": {},
    "maxRetries": 3
  }'
```

### 4. Query jobs

```bash
# Get job by ID
curl http://localhost:8080/api/v1/jobs/{job-id}

# List all jobs (paginated)
curl "http://localhost:8080/api/v1/jobs?page=0&size=20"

# List by status
curl "http://localhost:8080/api/v1/jobs?status=PENDING"

# Execution history
curl http://localhost:8080/api/v1/jobs/{job-id}/executions
```

### 5. Cancel / Retry

```bash
# Cancel (only PENDING)
curl -X DELETE http://localhost:8080/api/v1/jobs/{job-id}

# Retry failed/dead job
curl -X POST http://localhost:8080/api/v1/jobs/{job-id}/retry
```

## API Reference

| Method | Endpoint | Description |
|--------|----------|-------------|
| POST | `/api/v1/jobs` | Create job |
| GET | `/api/v1/jobs/{id}` | Get job |
| GET | `/api/v1/jobs` | List jobs (page, size, status) |
| DELETE | `/api/v1/jobs/{id}` | Cancel job |
| POST | `/api/v1/jobs/{id}/retry` | Retry failed/dead job |
| GET | `/api/v1/jobs/{id}/executions` | Execution history |

Swagger UI: http://localhost:8080/swagger-ui.html

## Sample Responses

**Create job (201):**

```json
{
  "id": "550e8400-e29b-41d4-a716-446655440000",
  "name": "hello-job",
  "description": "Says hello",
  "jobType": "ONE_TIME",
  "delaySeconds": 10,
  "payload": null,
  "status": "PENDING",
  "retryCount": 0,
  "maxRetries": 2,
  "nextRunAt": "2025-03-22T12:00:10Z",
  "lastRunAt": null,
  "createdAt": "2025-03-22T12:00:00Z",
  "updatedAt": "2025-03-22T12:00:00Z"
}
```

**Error (404):**

```json
{
  "error": "Job not found",
  "jobId": "00000000-0000-0000-0000-000000000099"
}
```

## Running with Docker Compose (Full Stack)

```bash
docker-compose up --build
```

App will be available at http://localhost:8080. Infrastructure uses hostnames (`postgres`, `redis`, `kafka`) from `application-docker.yml`.

## Tests

```bash
./mvnw test
```

- Unit tests: `JobServiceTest`, `RedisLockServiceTest`
- Integration test: `JobSchedulerIntegrationTest` (Testcontainers for Postgres, Redis; EmbeddedKafka)


