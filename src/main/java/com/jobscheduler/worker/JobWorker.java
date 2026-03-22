package com.jobscheduler.worker;

import com.jobscheduler.domain.Job;
import com.jobscheduler.domain.JobExecution;
import com.jobscheduler.domain.JobStatus;
import com.jobscheduler.domain.JobType;
import com.jobscheduler.event.JobCreatedEvent;
import com.jobscheduler.repository.JobExecutionRepository;
import com.jobscheduler.repository.JobRepository;
import com.jobscheduler.service.JobPublisherService;
import com.jobscheduler.service.JobService;
import com.jobscheduler.service.RedisLockService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.UUID;

/**
 * Kafka consumer that processes JobCreatedEvent messages.
 * Flow: idempotency check -> acquire Redis lock -> insert job_execution -> execute -> update DB -> release lock.
 * Manual ack only on success; on throw, message is redelivered.
 */
@Component
public class JobWorker {

    private static final Logger log = LoggerFactory.getLogger(JobWorker.class);

    private final JobRepository jobRepository;
    private final JobExecutionRepository jobExecutionRepository;
    private final JobExecutor jobExecutor;
    private final RedisLockService redisLockService;
    private final JobPublisherService jobPublisherService;
    private final JobService jobService;

    public JobWorker(JobRepository jobRepository,
                     JobExecutionRepository jobExecutionRepository,
                     JobExecutor jobExecutor,
                     RedisLockService redisLockService,
                     JobPublisherService jobPublisherService,
                     JobService jobService) {
        this.jobRepository = jobRepository;
        this.jobExecutionRepository = jobExecutionRepository;
        this.jobExecutor = jobExecutor;
        this.redisLockService = redisLockService;
        this.jobPublisherService = jobPublisherService;
        this.jobService = jobService;
    }

    @KafkaListener(topics = "job-events", groupId = "job-workers",
            containerFactory = "jobKafkaListenerContainerFactory")
    public void consume(JobCreatedEvent event, Acknowledgment ack,
                        @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
        log.debug("Consumed job event: jobId={}, executionId={}, topic={}", event.getJobId(), event.getExecutionId(), topic);

        // Skip DLQ topic - retry topic forwards there
        if (topic != null && topic.endsWith("-dlq")) {
            log.info("Skipping DLQ message for job {} - acknowledging without processing", event.getJobId());
            ack.acknowledge();
            return;
        }

        try {
            processJob(event);
            ack.acknowledge();
            log.debug("Successfully processed job {}, acknowledged", event.getJobId());
        } catch (Exception e) {
            log.error("Error processing job {}: {} - NOT acknowledging, message will be redelivered", event.getJobId(), e.getMessage(), e);
            throw e;
        }
    }

    /**
     * Processes job: idempotency check, lock, execute, update DB. Releases lock in finally.
     */
    private void processJob(JobCreatedEvent event) {
        UUID jobId = event.getJobId();
        String executionId = event.getExecutionId();
        String workerId = "worker-" + UUID.randomUUID();
        log.debug("Processing job {} with worker {}", jobId, workerId);

        if (jobRepository.findById(jobId).isEmpty()) {
            log.warn("Job {} not found in DB, skipping (may have been deleted)", jobId);
            return;
        }

        // Idempotency: skip if already executed
        if (jobExecutionRepository.existsByExecutionId(executionId)) {
            log.info("Execution {} already processed (idempotency), skipping duplicate", executionId);
            return;
        }

        long lockTtl = redisLockService.getLockTtlSeconds();
        if (!redisLockService.acquireLock(jobId.toString(), workerId, lockTtl)) {
            log.warn("Could not acquire lock for job {} - another worker has it, skipping", jobId);
            return;
        }

        try {
            Job job = jobRepository.findById(jobId).orElseThrow();
            job.setStatus(JobStatus.RUNNING);
            jobRepository.save(job);

            JobExecution execution = new JobExecution();
            execution.setJobId(jobId);
            execution.setExecutionId(executionId);
            execution.setStatus("RUNNING");
            execution.setStartedAt(Instant.now());
            execution.setAttemptNumber(event.getAttemptNumber());
            jobExecutionRepository.save(execution);

            jobExecutor.execute(event.getName(), event.getPayload());

            execution.setStatus("SUCCESS");
            execution.setCompletedAt(Instant.now());
            jobExecutionRepository.save(execution);

            job.setLastRunAt(Instant.now());
            if (job.getJobType() == JobType.CRON) {
                // CRON: compute next run, reset to PENDING for next scheduled execution
                Instant nextRun = jobService.computeNextCronRun(job.getCronExpression(), Instant.now());
                job.setNextRunAt(nextRun);
                job.setStatus(JobStatus.PENDING);
            } else {
                // ONE_TIME: mark as SUCCESS, no more runs
                job.setStatus(JobStatus.SUCCESS);
            }
            jobRepository.save(job);
            redisLockService.invalidateJobCache(jobId);
            log.info("Job {} completed successfully: status={}", jobId, job.getStatus());

        } catch (Exception e) {
            log.error("Job {} failed: {}", jobId, e.getMessage(), e);
            handleJobFailure(jobId, executionId, event, e);
        } finally {
            redisLockService.releaseLock(jobId.toString(), workerId);
        }
    }

    /**
     * Handles job failure: update execution to FAILED, increment retry_count.
     * If retry_count >= max_retries: publish to DLQ, set job DEAD.
     * Else: republish to job-events for retry.
     */
    private void handleJobFailure(UUID jobId, String executionId, JobCreatedEvent event, Exception e) {
        log.debug("Handling failure for job {}: {}", jobId, e.getMessage());
        Job job = jobRepository.findById(jobId).orElse(null);
        if (job == null) {
            log.warn("Job {} not found when handling failure, skipping", jobId);
            return;
        }

        jobExecutionRepository.findByExecutionId(executionId).ifPresent(exec -> {
            exec.setStatus("FAILED");
            exec.setCompletedAt(Instant.now());
            exec.setErrorMessage(e.getMessage());
            jobExecutionRepository.save(exec);
        });

        job.setRetryCount(job.getRetryCount() + 1);
        job.setLastRunAt(Instant.now());
        job.setStatus(JobStatus.FAILED);
        jobRepository.save(job);
        redisLockService.invalidateJobCache(jobId);

        if (job.getRetryCount() >= job.getMaxRetries()) {
            log.info("Job {} exceeded max retries ({}), publishing to DLQ", jobId, job.getMaxRetries());
            job.setStatus(JobStatus.DEAD);
            jobRepository.save(job);
            JobCreatedEvent dlqEvent = new JobCreatedEvent(
                    event.getJobId(), event.getName(), event.getPayload(),
                    executionId, event.getScheduledAt(), event.getAttemptNumber() + 1
            );
            jobPublisherService.publishToDlq(dlqEvent);
        } else {
            log.info("Job {} failed (retry {}/{}), republishing for retry", jobId, job.getRetryCount(), job.getMaxRetries());
            JobCreatedEvent retryEvent = new JobCreatedEvent(
                    event.getJobId(), event.getName(), event.getPayload(),
                    executionId + "_retry_" + job.getRetryCount(),
                    Instant.now(), event.getAttemptNumber() + 1
            );
            jobPublisherService.publishJobEvent(retryEvent);
        }
    }
}
