package com.jobscheduler.repository;

import com.jobscheduler.domain.JobExecution;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** JPA repository for job_executions. existsByExecutionId for idempotency check. */
public interface JobExecutionRepository extends JpaRepository<JobExecution, UUID> {

    Optional<JobExecution> findByExecutionId(String executionId);

    boolean existsByExecutionId(String executionId);

    List<JobExecution> findByJobIdOrderByStartedAtDesc(UUID jobId, Pageable pageable);
}
