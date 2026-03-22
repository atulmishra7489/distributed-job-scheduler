package com.jobscheduler.service;

import com.jobscheduler.domain.Job;
import com.jobscheduler.domain.JobStatus;
import com.jobscheduler.event.JobCreatedEvent;
import com.jobscheduler.repository.JobRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.List;

/**
 * Scheduled poller that runs periodically to find due PENDING jobs and publish them to Kafka.
 * Poll interval is configured via scheduler.poll-interval-ms (default 5000ms).
 */
@Service
public class JobPollerService {

    private static final Logger log = LoggerFactory.getLogger(JobPollerService.class);

    private final JobRepository jobRepository;
    private final JobPublisherService jobPublisherService;
    private final JobService jobService;

    public JobPollerService(JobRepository jobRepository,
                            JobPublisherService jobPublisherService,
                            JobService jobService) {
        this.jobRepository = jobRepository;
        this.jobPublisherService = jobPublisherService;
        this.jobService = jobService;
    }

    /**
     * Polls for jobs with status PENDING and next_run_at <= now; publishes each to Kafka.
     */
    @Scheduled(fixedDelayString = "${scheduler.poll-interval-ms:5000}")
    public void pollDueJobs() {
        Instant now = Instant.now();
        List<Job> dueJobs = jobRepository.findByStatusAndNextRunAtBefore(JobStatus.PENDING, now);
        log.debug("Poller found {} due jobs", dueJobs.size());

        for (Job job : dueJobs) {
            try {
                JobCreatedEvent event = jobService.buildJobCreatedEvent(job);
                job.setStatus(JobStatus.RUNNING);
                jobRepository.save(job);
                jobPublisherService.publishJobEvent(event);
                log.info("Published due job {} ({}) to Kafka", job.getId(), job.getName());
            } catch (Exception e) {
                log.error("Failed to publish job {}: {} - reverting status to PENDING", job.getId(), e.getMessage(), e);
                job.setStatus(JobStatus.PENDING);
                jobRepository.save(job);
            }
        }
    }
}
