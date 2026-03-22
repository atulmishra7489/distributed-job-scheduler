package com.jobscheduler.domain;

/** Job scheduling type. */
public enum JobType {
    CRON,       // Recurring via cron expression
    ONE_TIME    // Single run after delay seconds
}
