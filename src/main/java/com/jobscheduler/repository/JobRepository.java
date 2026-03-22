package com.jobscheduler.repository;

import com.jobscheduler.domain.Job;
import com.jobscheduler.domain.JobStatus;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/** JPA repository for jobs. findByStatusAndNextRunAtBefore used by poller. */
public interface JobRepository extends JpaRepository<Job, UUID> {

    Page<Job> findByStatus(JobStatus status, Pageable pageable);

    Page<Job> findAll(Pageable pageable);

    List<Job> findByStatusAndNextRunAtBefore(JobStatus status, Instant now);
}
