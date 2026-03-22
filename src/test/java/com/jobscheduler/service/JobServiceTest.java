package com.jobscheduler.service;

import com.jobscheduler.api.dto.CreateJobRequest;
import com.jobscheduler.api.dto.JobResponse;
import com.jobscheduler.domain.Job;
import com.jobscheduler.domain.JobStatus;
import com.jobscheduler.domain.JobType;
import com.jobscheduler.exception.JobNotFoundException;
import com.jobscheduler.repository.JobExecutionRepository;
import com.jobscheduler.repository.JobRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class JobServiceTest {

    @Mock
    private JobRepository jobRepository;

    @Mock
    private JobExecutionRepository jobExecutionRepository;

    @Mock
    private JobPublisherService jobPublisherService;

    @Mock
    private RedisLockService redisLockService;

    private JobService jobService;

    @BeforeEach
    void setUp() {
        jobService = new JobService(
                jobRepository,
                jobExecutionRepository,
                new com.fasterxml.jackson.databind.ObjectMapper(),
                jobPublisherService,
                redisLockService
        );
    }

    @Test
    void createJob_oneTime_setsNextRunAt() {
        CreateJobRequest request = new CreateJobRequest();
        request.setName("test-job");
        request.setJobType(JobType.ONE_TIME);
        request.setDelaySeconds(60L);
        request.setMaxRetries(3);

        Job savedJob = new Job();
        savedJob.setId(UUID.randomUUID());
        savedJob.setName(request.getName());
        savedJob.setJobType(JobType.ONE_TIME);
        savedJob.setDelaySeconds(60L);
        savedJob.setStatus(JobStatus.PENDING);
        savedJob.setNextRunAt(Instant.now().plusSeconds(60));
        when(jobRepository.save(any(Job.class))).thenAnswer(inv -> {
            Job j = inv.getArgument(0);
            j.setId(savedJob.getId());
            j.setNextRunAt(Instant.now().plusSeconds(60));
            return j;
        });

        JobResponse response = jobService.createJob(request);

        assertThat(response).isNotNull();
        assertThat(response.getName()).isEqualTo("test-job");
        assertThat(response.getJobType()).isEqualTo(JobType.ONE_TIME);
        verify(jobPublisherService).publishJobEvent(any());
    }

    @Test
    void createJob_cron_validatesExpression() {
        CreateJobRequest request = new CreateJobRequest();
        request.setName("cron-job");
        request.setJobType(JobType.CRON);
        request.setCronExpression("0 * * * * ?");
        request.setMaxRetries(2);

        when(jobRepository.save(any(Job.class))).thenAnswer(inv -> {
            Job j = inv.getArgument(0);
            j.setId(UUID.randomUUID());
            j.setNextRunAt(Instant.now().plusSeconds(60));
            return j;
        });

        JobResponse response = jobService.createJob(request);

        assertThat(response).isNotNull();
        assertThat(response.getJobType()).isEqualTo(JobType.CRON);
        verify(jobRepository).save(any(Job.class));
    }

    @Test
    void createJob_cron_invalidExpression_throws() {
        CreateJobRequest request = new CreateJobRequest();
        request.setName("bad-cron");
        request.setJobType(JobType.CRON);
        request.setCronExpression("invalid");

        assertThatThrownBy(() -> jobService.createJob(request))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Invalid cron");
        verify(jobRepository, never()).save(any());
    }

    @Test
    void createJob_oneTime_missingDelay_throws() {
        CreateJobRequest request = new CreateJobRequest();
        request.setName("one-time");
        request.setJobType(JobType.ONE_TIME);
        request.setDelaySeconds(null);

        assertThatThrownBy(() -> jobService.createJob(request))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void getJob_notFound_throws() {
        UUID id = UUID.randomUUID();
        when(redisLockService.getCachedJob(id)).thenReturn(null);
        when(jobRepository.findById(id)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> jobService.getJob(id))
                .isInstanceOf(JobNotFoundException.class)
                .extracting("jobId").isEqualTo(id);
    }

    @Test
    void getJob_returnsFromCache() {
        UUID id = UUID.randomUUID();
        Job job = createTestJob(id);
        when(redisLockService.getCachedJob(id)).thenReturn(job);

        JobResponse response = jobService.getJob(id);

        assertThat(response.getId()).isEqualTo(id);
        verify(jobRepository, never()).findById(any());
    }

    @Test
    void getJob_fallbackToDb() {
        UUID id = UUID.randomUUID();
        Job job = createTestJob(id);
        when(redisLockService.getCachedJob(id)).thenReturn(null);
        when(jobRepository.findById(id)).thenReturn(Optional.of(job));

        JobResponse response = jobService.getJob(id);

        assertThat(response.getId()).isEqualTo(id);
        verify(redisLockService).cacheJob(job);
    }

    @Test
    void cancelJob_pending_succeeds() {
        UUID id = UUID.randomUUID();
        Job job = createTestJob(id);
        job.setStatus(JobStatus.PENDING);
        when(jobRepository.findById(id)).thenReturn(Optional.of(job));
        when(jobRepository.save(any(Job.class))).thenAnswer(inv -> inv.getArgument(0));

        jobService.cancelJob(id);

        verify(jobRepository).save(argThat(j -> j.getStatus() == JobStatus.CANCELLED));
        verify(redisLockService).invalidateJobCache(id);
    }

    @Test
    void cancelJob_running_throws() {
        UUID id = UUID.randomUUID();
        Job job = createTestJob(id);
        job.setStatus(JobStatus.RUNNING);
        when(jobRepository.findById(id)).thenReturn(Optional.of(job));

        assertThatThrownBy(() -> jobService.cancelJob(id))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Cannot cancel");
        verify(jobRepository, never()).save(any());
    }

    private Job createTestJob(UUID id) {
        Job job = new Job();
        job.setId(id);
        job.setName("test");
        job.setJobType(JobType.ONE_TIME);
        job.setStatus(JobStatus.PENDING);
        job.setNextRunAt(Instant.now());
        return job;
    }
}
