package com.jobscheduler.api.dto;

import com.jobscheduler.domain.JobType;
import jakarta.validation.constraints.*;
import java.util.Map;

/** Request DTO for creating a job. CRON requires cronExpression; ONE_TIME requires delaySeconds. */
public class CreateJobRequest {

    @NotBlank(message = "Job name is required")
    private String name;

    private String description;

    @NotNull(message = "Job type is required")
    private JobType jobType;

    private String cronExpression;

    private Long delaySeconds;

    private Map<String, Object> payload;

    @Min(0)
    @Max(10)
    private int maxRetries = 3;

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public String getDescription() {
        return description;
    }

    public void setDescription(String description) {
        this.description = description;
    }

    public JobType getJobType() {
        return jobType;
    }

    public void setJobType(JobType jobType) {
        this.jobType = jobType;
    }

    public String getCronExpression() {
        return cronExpression;
    }

    public void setCronExpression(String cronExpression) {
        this.cronExpression = cronExpression;
    }

    public Long getDelaySeconds() {
        return delaySeconds;
    }

    public void setDelaySeconds(Long delaySeconds) {
        this.delaySeconds = delaySeconds;
    }

    public Map<String, Object> getPayload() {
        return payload;
    }

    public void setPayload(Map<String, Object> payload) {
        this.payload = payload;
    }

    public int getMaxRetries() {
        return maxRetries;
    }

    public void setMaxRetries(int maxRetries) {
        this.maxRetries = maxRetries;
    }
}
