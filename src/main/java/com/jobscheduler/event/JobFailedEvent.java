package com.jobscheduler.event;

import java.time.Instant;
import java.util.UUID;

/** Event for job failures. Reserved for future use (e.g. metrics, alerts). */
public class JobFailedEvent {

    private UUID jobId;
    private String executionId;
    private String errorMessage;
    private Instant failedAt;
    private int attemptNumber;

    public JobFailedEvent() {
    }

    public JobFailedEvent(UUID jobId, String executionId, String errorMessage,
                          Instant failedAt, int attemptNumber) {
        this.jobId = jobId;
        this.executionId = executionId;
        this.errorMessage = errorMessage;
        this.failedAt = failedAt;
        this.attemptNumber = attemptNumber;
    }

    public UUID getJobId() {
        return jobId;
    }

    public void setJobId(UUID jobId) {
        this.jobId = jobId;
    }

    public String getExecutionId() {
        return executionId;
    }

    public void setExecutionId(String executionId) {
        this.executionId = executionId;
    }

    public String getErrorMessage() {
        return errorMessage;
    }

    public void setErrorMessage(String errorMessage) {
        this.errorMessage = errorMessage;
    }

    public Instant getFailedAt() {
        return failedAt;
    }

    public void setFailedAt(Instant failedAt) {
        this.failedAt = failedAt;
    }

    public int getAttemptNumber() {
        return attemptNumber;
    }

    public void setAttemptNumber(int attemptNumber) {
        this.attemptNumber = attemptNumber;
    }
}
