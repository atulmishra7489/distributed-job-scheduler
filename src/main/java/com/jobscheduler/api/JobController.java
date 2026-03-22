package com.jobscheduler.api;

import com.jobscheduler.api.dto.CreateJobRequest;
import com.jobscheduler.api.dto.ExecutionResponse;
import com.jobscheduler.api.dto.JobResponse;
import com.jobscheduler.domain.JobStatus;
import com.jobscheduler.service.JobService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.UUID;

/**
 * REST API for job management. All endpoints under /api/v1/jobs.
 */
@RestController
@RequestMapping("/api/v1/jobs")
@Tag(name = "Jobs", description = "Job management APIs")
public class JobController {

    private static final Logger log = LoggerFactory.getLogger(JobController.class);

    private final JobService jobService;

    public JobController(JobService jobService) {
        this.jobService = jobService;
    }

    @PostMapping
    @Operation(summary = "Create a new job")
    public ResponseEntity<JobResponse> createJob(@Valid @RequestBody CreateJobRequest request) {
        log.info("POST /api/v1/jobs - create job: name={}", request.getName());
        JobResponse response = jobService.createJob(request);
        return ResponseEntity.status(HttpStatus.CREATED).body(response);
    }

    @GetMapping("/{id}")
    @Operation(summary = "Get job details")
    public ResponseEntity<JobResponse> getJob(@PathVariable UUID id) {
        log.debug("GET /api/v1/jobs/{}", id);
        JobResponse response = jobService.getJob(id);
        return ResponseEntity.ok(response);
    }

    @GetMapping
    @Operation(summary = "List all jobs with pagination")
    public ResponseEntity<org.springframework.data.domain.Page<JobResponse>> listJobs(
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "20") int size,
            @RequestParam(required = false) JobStatus status) {
        log.debug("GET /api/v1/jobs - list: page={}, size={}, status={}", page, size, status);
        Pageable pageable = PageRequest.of(page, size);
        return ResponseEntity.ok(jobService.listJobs(pageable, status));
    }

    @DeleteMapping("/{id}")
    @Operation(summary = "Cancel a job")
    public ResponseEntity<Void> cancelJob(@PathVariable UUID id) {
        log.info("DELETE /api/v1/jobs/{} - cancel job", id);
        jobService.cancelJob(id);
        return ResponseEntity.noContent().build();
    }

    @PostMapping("/{id}/retry")
    @Operation(summary = "Manually retry a failed or dead job")
    public ResponseEntity<JobResponse> retryJob(@PathVariable UUID id) {
        log.info("POST /api/v1/jobs/{}/retry", id);
        JobResponse response = jobService.retryJob(id);
        return ResponseEntity.ok(response);
    }

    @GetMapping("/{id}/executions")
    @Operation(summary = "Get execution history for a job")
    public ResponseEntity<List<ExecutionResponse>> getExecutions(
            @PathVariable UUID id,
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "10") int size) {
        log.debug("GET /api/v1/jobs/{}/executions - page={}, size={}", id, page, size);
        Pageable pageable = PageRequest.of(page, size);
        List<ExecutionResponse> executions = jobService.getExecutionHistory(id, pageable);
        return ResponseEntity.ok(executions);
    }
}
