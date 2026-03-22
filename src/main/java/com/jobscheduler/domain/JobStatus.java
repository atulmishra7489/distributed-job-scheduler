package com.jobscheduler.domain;

/** Job lifecycle status. */
public enum JobStatus {
    PENDING,    // Waiting to be picked up by poller or worker
    RUNNING,    // Currently executing
    SUCCESS,    // Completed successfully
    FAILED,     // Failed, will retry if retry_count < max_retries
    CANCELLED,  // Manually cancelled (only from PENDING)
    DEAD        // Max retries exceeded, moved to DLQ
}
