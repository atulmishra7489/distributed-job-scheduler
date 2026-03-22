package com.jobscheduler.exception;

import java.util.UUID;

/** Thrown when a job by ID is not found. Mapped to 404 by GlobalExceptionHandler. */
public class JobNotFoundException extends RuntimeException {

    private final UUID jobId;

    public JobNotFoundException(UUID jobId) {
        super("Job not found: " + jobId);
        this.jobId = jobId;
    }

    public UUID getJobId() {
        return jobId;
    }
}
