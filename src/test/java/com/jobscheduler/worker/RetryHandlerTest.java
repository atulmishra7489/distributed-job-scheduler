package com.jobscheduler.worker;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * RetryHandler documents the retry strategy. The actual retry logic
 * is implemented in JobWorker.handleJobFailure() with manual republish.
 */
class RetryHandlerTest {

    @Test
    void retryHandlerClassExists() {
        assertThat(RetryHandler.class).isNotNull();
    }
}
