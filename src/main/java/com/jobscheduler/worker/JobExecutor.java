package com.jobscheduler.worker;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Executes the actual job logic. Currently simulates work with Thread.sleep(1000).
 * In production, would invoke real logic (HTTP, file processing, etc.) based on payload.
 */
@Component
public class JobExecutor {

    private static final Logger log = LoggerFactory.getLogger(JobExecutor.class);

    /**
     * Executes the job. Simulates 1s work. In production, dispatch by payload type.
     */
    public void execute(String jobName, String payload) throws Exception {
        log.info("Executing job: {} with payload: {}", jobName, payload);
        Thread.sleep(1000);
        log.info("Job completed successfully: {}", jobName);
    }
}
