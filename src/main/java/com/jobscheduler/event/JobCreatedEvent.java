package com.jobscheduler.event;

import java.time.Instant;
import java.util.UUID;

/** Kafka message payload. executionId = idempotency key (jobId + scheduledAt). */
public class JobCreatedEvent {

    private UUID jobId;
    private String name;
    private String payload;
    private String executionId;
    private Instant scheduledAt;
    private int attemptNumber;

    public JobCreatedEvent() {
    }

    public JobCreatedEvent(UUID jobId, String name, String payload, String executionId,
                           Instant scheduledAt, int attemptNumber) {
        this.jobId = jobId;
        this.name = name;
        this.payload = payload;
        this.executionId = executionId;
        this.scheduledAt = scheduledAt;
        this.attemptNumber = attemptNumber;
    }

    public UUID getJobId() {
        return jobId;
    }

    public void setJobId(UUID jobId) {
        this.jobId = jobId;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public String getPayload() {
        return payload;
    }

    public void setPayload(String payload) {
        this.payload = payload;
    }

    public String getExecutionId() {
        return executionId;
    }

    public void setExecutionId(String executionId) {
        this.executionId = executionId;
    }

    public Instant getScheduledAt() {
        return scheduledAt;
    }

    public void setScheduledAt(Instant scheduledAt) {
        this.scheduledAt = scheduledAt;
    }

    public int getAttemptNumber() {
        return attemptNumber;
    }

    public void setAttemptNumber(int attemptNumber) {
        this.attemptNumber = attemptNumber;
    }
}
