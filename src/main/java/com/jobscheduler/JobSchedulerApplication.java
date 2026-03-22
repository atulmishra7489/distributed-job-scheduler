package com.jobscheduler;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Main entry point for the Distributed Job Scheduler application.
 * Enables scheduling for the JobPollerService that polls due jobs periodically.
 */
@SpringBootApplication
@EnableScheduling
public class JobSchedulerApplication {

    private static final Logger log = LoggerFactory.getLogger(JobSchedulerApplication.class);

    public static void main(String[] args) {
        log.info("Starting Job Scheduler Application");
        SpringApplication.run(JobSchedulerApplication.class, args);
        log.info("Job Scheduler Application started successfully");
    }
}
