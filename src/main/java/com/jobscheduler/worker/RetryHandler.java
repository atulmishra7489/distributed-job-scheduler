package com.jobscheduler.worker;

/**
 * Retry strategy documentation.
 *
 * JobWorker implements manual retry with republish:
 * - On failure: increment retry_count, update job_executions to FAILED
 * - If retry_count < max_retries: republish with executionId + "_retry_" + retryCount
 * - If retry_count >= max_retries: publish to DLQ, set job status DEAD
 *
 * Exponential backoff could be added by delaying republish (2s → 4s → 8s, max 30s).
 * RetryTopicConfiguration not used: manual flow gives full control over DB state.
 */
public class RetryHandler {
}
