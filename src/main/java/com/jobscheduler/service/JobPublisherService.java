package com.jobscheduler.service;

import com.jobscheduler.config.KafkaConfig;
import com.jobscheduler.event.JobCreatedEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

/**
 * Publishes job events to Kafka. Uses job-events for normal execution, job-events-dlq for dead jobs.
 * Message key = jobId ensures ordering per job within a partition.
 */
@Service
public class JobPublisherService {

    private static final Logger log = LoggerFactory.getLogger(JobPublisherService.class);

    private final KafkaTemplate<String, JobCreatedEvent> kafkaTemplate;

    public JobPublisherService(KafkaTemplate<String, JobCreatedEvent> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    /**
     * Publishes job event to job-events topic. Key = jobId for partition ordering.
     */
    public void publishJobEvent(JobCreatedEvent event) {
        String key = event.getJobId().toString();
        log.debug("Publishing job event to {}: jobId={}, executionId={}", KafkaConfig.JOB_EVENTS_TOPIC, key, event.getExecutionId());
        CompletableFuture<SendResult<String, JobCreatedEvent>> future =
                kafkaTemplate.send(KafkaConfig.JOB_EVENTS_TOPIC, key, event);

        future.whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("Failed to publish job event for job {}", event.getJobId(), ex);
            } else {
                log.debug("Published job event for job {} to partition {}", event.getJobId(),
                        result.getRecordMetadata().partition());
            }
        });
    }

    /**
     * Publishes job to DLQ after max retries exceeded. Used by JobWorker on job failure.
     */
    public void publishToDlq(JobCreatedEvent event) {
        String key = event.getJobId().toString();
        log.info("Publishing job {} to DLQ (max retries exceeded)", key);
        kafkaTemplate.send(KafkaConfig.JOB_EVENTS_DLQ_TOPIC, key, event)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Failed to publish job to DLQ for job {}", event.getJobId(), ex);
                    } else {
                        log.info("Published job {} to DLQ after max retries exceeded", event.getJobId());
                    }
                });
    }
}
