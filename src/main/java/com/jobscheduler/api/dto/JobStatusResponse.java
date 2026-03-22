package com.jobscheduler.api.dto;

import com.jobscheduler.domain.JobStatus;

import java.time.Instant;
import java.util.UUID;

/** Lightweight response with job status and timing info. */
public class JobStatusResponse {

    private UUID id;
    private JobStatus status;
    private Instant nextRunAt;
    private Instant lastRunAt;

    public JobStatusResponse(UUID id, JobStatus status, Instant nextRunAt, Instant lastRunAt) {
        this.id = id;
        this.status = status;
        this.nextRunAt = nextRunAt;
        this.lastRunAt = lastRunAt;
    }

    public UUID getId() {
        return id;
    }

    public void setId(UUID id) {
        this.id = id;
    }

    public JobStatus getStatus() {
        return status;
    }

    public void setStatus(JobStatus status) {
        this.status = status;
    }

    public Instant getNextRunAt() {
        return nextRunAt;
    }

    public void setNextRunAt(Instant nextRunAt) {
        this.nextRunAt = nextRunAt;
    }

    public Instant getLastRunAt() {
        return lastRunAt;
    }

    public void setLastRunAt(Instant lastRunAt) {
        this.lastRunAt = lastRunAt;
    }
}
