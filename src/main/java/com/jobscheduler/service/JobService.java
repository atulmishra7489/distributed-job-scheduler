package com.jobscheduler.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.jobscheduler.api.dto.CreateJobRequest;
import com.jobscheduler.api.dto.JobResponse;
import com.jobscheduler.domain.Job;
import com.jobscheduler.domain.JobStatus;
import com.jobscheduler.domain.JobType;
import com.jobscheduler.event.JobCreatedEvent;
import com.jobscheduler.exception.JobNotFoundException;
import com.jobscheduler.repository.JobExecutionRepository;
import com.jobscheduler.repository.JobRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.scheduling.support.CronExpression;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Core service for job lifecycle management.
 * Handles create, get, list, cancel, retry operations with Redis caching and Kafka publishing.
 */
@Service
public class JobService {

    private static final Logger log = LoggerFactory.getLogger(JobService.class);

    private final JobRepository jobRepository;
    private final JobExecutionRepository jobExecutionRepository;
    private final ObjectMapper objectMapper;
    private final JobPublisherService jobPublisherService;
    private final RedisLockService redisLockService;

    public JobService(JobRepository jobRepository,
                     JobExecutionRepository jobExecutionRepository,
                     ObjectMapper objectMapper,
                     JobPublisherService jobPublisherService,
                     RedisLockService redisLockService) {
        this.jobRepository = jobRepository;
        this.jobExecutionRepository = jobExecutionRepository;
        this.objectMapper = objectMapper;
        this.jobPublisherService = jobPublisherService;
        this.redisLockService = redisLockService;
    }

    /**
     * Creates a new job, validates input, computes nextRunAt, persists to DB, and publishes to Kafka.
     */
    @Transactional
    public JobResponse createJob(CreateJobRequest request) {
        log.debug("Creating job: name={}, type={}", request.getName(), request.getJobType());
        validateCreateRequest(request);

        Job job = new Job();
        job.setName(request.getName());
        job.setDescription(request.getDescription());
        job.setJobType(request.getJobType());
        job.setMaxRetries(request.getMaxRetries());
        job.setStatus(JobStatus.PENDING);

        String payloadJson = serializePayload(request.getPayload());
        job.setPayload(payloadJson);

        if (request.getJobType() == JobType.CRON) {
            job.setCronExpression(request.getCronExpression());
            job.setNextRunAt(computeNextCronRun(request.getCronExpression(), Instant.now()));
        } else {
            long delaySeconds = request.getDelaySeconds() != null ? request.getDelaySeconds() : 0L;
            job.setDelaySeconds(delaySeconds);
            job.setNextRunAt(Instant.now().plusSeconds(delaySeconds));
        }

        job = jobRepository.save(job);
        log.info("Created job: id={}, name={}, nextRunAt={}", job.getId(), job.getName(), job.getNextRunAt());

        JobCreatedEvent event = buildJobCreatedEvent(job);
        jobPublisherService.publishJobEvent(event);

        return JobResponse.from(job);
    }

    /**
     * Retrieves job by ID. Checks Redis cache first, falls back to DB.
     */
    public JobResponse getJob(UUID jobId) {
        log.debug("Getting job: id={}", jobId);
        Job job = getJobFromCacheOrDb(jobId);
        return JobResponse.from(job);
    }

    /**
     * Cancels a job. Only allowed when status is PENDING.
     */
    @Transactional
    public void cancelJob(UUID jobId) {
        log.debug("Attempting to cancel job: id={}", jobId);
        Job job = jobRepository.findById(jobId)
                .orElseThrow(() -> new JobNotFoundException(jobId));

        if (job.getStatus() != JobStatus.PENDING) {
            log.warn("Cannot cancel job {} - invalid status: {}", jobId, job.getStatus());
            throw new IllegalStateException(
                    "Cannot cancel job with status " + job.getStatus() + ". Only PENDING jobs can be cancelled.");
        }

        job.setStatus(JobStatus.CANCELLED);
        jobRepository.save(job);
        redisLockService.invalidateJobCache(jobId);
        log.info("Cancelled job: id={}", jobId);
    }

    /**
     * Lists jobs with optional status filter. Supports pagination.
     */
    public Page<JobResponse> listJobs(Pageable pageable, JobStatus status) {
        log.debug("Listing jobs: page={}, size={}, statusFilter={}", pageable.getPageNumber(), pageable.getPageSize(), status);
        Page<Job> jobs = status != null
                ? jobRepository.findByStatus(status, pageable)
                : jobRepository.findAll(pageable);
        return jobs.map(JobResponse::from);
    }

    /**
     * Manually retries a FAILED or DEAD job. Resets status to PENDING and republishes to Kafka.
     */
    @Transactional
    public JobResponse retryJob(UUID jobId) {
        log.debug("Attempting to retry job: id={}", jobId);
        Job job = jobRepository.findById(jobId)
                .orElseThrow(() -> new JobNotFoundException(jobId));

        if (job.getStatus() != JobStatus.FAILED && job.getStatus() != JobStatus.DEAD) {
            log.warn("Cannot retry job {} - invalid status: {}", jobId, job.getStatus());
            throw new IllegalStateException(
                    "Cannot retry job with status " + job.getStatus() + ". Only FAILED or DEAD jobs can be retried.");
        }

        job.setStatus(JobStatus.PENDING);
        job.setRetryCount(job.getRetryCount() + 1);

        Instant nextRun = job.getJobType() == JobType.CRON
                ? computeNextCronRun(job.getCronExpression(), Instant.now())
                : Instant.now();
        job.setNextRunAt(nextRun);

        job = jobRepository.save(job);
        redisLockService.invalidateJobCache(jobId);

        JobCreatedEvent event = buildJobCreatedEvent(job);
        jobPublisherService.publishJobEvent(event);
        log.info("Retried job: id={}, newRetryCount={}, nextRunAt={}", jobId, job.getRetryCount(), job.getNextRunAt());

        return JobResponse.from(job);
    }

    /**
     * Returns paginated execution history for a job.
     */
    public List<com.jobscheduler.api.dto.ExecutionResponse> getExecutionHistory(UUID jobId, Pageable pageable) {
        log.debug("Getting execution history for job: id={}", jobId);
        if (!jobRepository.existsById(jobId)) {
            throw new JobNotFoundException(jobId);
        }
        return jobExecutionRepository.findByJobIdOrderByStartedAtDesc(jobId, pageable)
                .stream()
                .map(com.jobscheduler.api.dto.ExecutionResponse::from)
                .toList();
    }

    /**
     * Fetches job from Redis cache first; on cache miss, loads from DB and caches.
     */
    private Job getJobFromCacheOrDb(UUID jobId) {
        Job cached = redisLockService.getCachedJob(jobId);
        if (cached != null) {
            log.debug("Job {} served from cache", jobId);
            return cached;
        }
        log.debug("Job {} cache miss, loading from DB", jobId);
        Job job = jobRepository.findById(jobId)
                .orElseThrow(() -> new JobNotFoundException(jobId));
        redisLockService.cacheJob(job);
        return job;
    }

    /** Validates CRON expression for CRON jobs; validates delaySeconds for ONE_TIME jobs. */
    private void validateCreateRequest(CreateJobRequest request) {
        if (request.getJobType() == JobType.CRON) {
            if (request.getCronExpression() == null || request.getCronExpression().isBlank()) {
                throw new IllegalArgumentException("Cron expression is required for CRON jobs");
            }
            if (!CronExpression.isValidExpression(request.getCronExpression())) {
                throw new IllegalArgumentException("Invalid cron expression: " + request.getCronExpression());
            }
        } else {
            if (request.getDelaySeconds() == null || request.getDelaySeconds() < 0) {
                throw new IllegalArgumentException("Delay seconds is required and must be non-negative for ONE_TIME jobs");
            }
        }
    }

    /** Serializes payload Map to JSON string for storage. */
    private String serializePayload(java.util.Map<String, Object> payload) {
        if (payload == null || payload.isEmpty()) {
            return "{}";
        }
        try {
            return objectMapper.writeValueAsString(payload);
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize payload", e);
            throw new IllegalArgumentException("Invalid payload: must be valid JSON", e);
        }
    }

    /** Computes next run time from cron expression. */
    public Instant computeNextCronRun(String cronExpression, Instant from) {
        if (cronExpression == null || cronExpression.isBlank()) {
            return null;
        }
        CronExpression cron = CronExpression.parse(cronExpression);
        return cron.next(from);
    }

    /**
     * Builds JobCreatedEvent with idempotency key: jobId + scheduledRunAt (ensures exactly-once).
     */
    public JobCreatedEvent buildJobCreatedEvent(Job job) {
        String executionId = job.getId() + "_" + job.getNextRunAt().toEpochMilli();
        return new JobCreatedEvent(
                job.getId(),
                job.getName(),
                job.getPayload(),
                executionId,
                job.getNextRunAt(),
                1
        );
    }

    public Job getJobEntity(UUID jobId) {
        return getJobFromCacheOrDb(jobId);
    }
}
