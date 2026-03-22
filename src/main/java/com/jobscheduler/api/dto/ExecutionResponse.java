package com.jobscheduler.api.dto;

import com.jobscheduler.domain.JobExecution;

import java.time.Instant;
import java.util.UUID;

/** Response DTO for job execution history. */
public class ExecutionResponse {

    private UUID id;
    private UUID jobId;
    private String executionId;
    private String status;
    private Instant startedAt;
    private Instant completedAt;
    private String errorMessage;
    private int attemptNumber;

    public static ExecutionResponse from(JobExecution execution) {
        ExecutionResponse response = new ExecutionResponse();
        response.setId(execution.getId());
        response.setJobId(execution.getJobId());
        response.setExecutionId(execution.getExecutionId());
        response.setStatus(execution.getStatus());
        response.setStartedAt(execution.getStartedAt());
        response.setCompletedAt(execution.getCompletedAt());
        response.setErrorMessage(execution.getErrorMessage());
        response.setAttemptNumber(execution.getAttemptNumber());
        return response;
    }

    // Getters and Setters

    public UUID getId() {
        return id;
    }

    public void setId(UUID id) {
        this.id = id;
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

    public String getStatus() {
        return status;
    }

    public void setStatus(String status) {
        this.status = status;
    }

    public Instant getStartedAt() {
        return startedAt;
    }

    public void setStartedAt(Instant startedAt) {
        this.startedAt = startedAt;
    }

    public Instant getCompletedAt() {
        return completedAt;
    }

    public void setCompletedAt(Instant completedAt) {
        this.completedAt = completedAt;
    }

    public String getErrorMessage() {
        return errorMessage;
    }

    public void setErrorMessage(String errorMessage) {
        this.errorMessage = errorMessage;
    }

    public int getAttemptNumber() {
        return attemptNumber;
    }

    public void setAttemptNumber(int attemptNumber) {
        this.attemptNumber = attemptNumber;
    }
}
