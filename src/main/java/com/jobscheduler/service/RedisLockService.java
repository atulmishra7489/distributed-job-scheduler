package com.jobscheduler.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.jobscheduler.domain.Job;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

/**
 * Redis-based distributed locking and job cache.
 * Lock: SETNX with TTL; only lock holder can release (Lua script). Key: job:lock:{jobId}
 * Cache: Job objects cached for getJob. Key: job:cache:{jobId}, TTL 300s.
 */
@Service
public class RedisLockService {

    private static final Logger log = LoggerFactory.getLogger(RedisLockService.class);
    private static final String LOCK_KEY_PREFIX = "job:lock:";
    private static final String CACHE_KEY_PREFIX = "job:cache:";

    private final RedisTemplate<String, String> redisTemplate;
    private final ObjectMapper objectMapper;

    @Value("${redis.lock.ttl-seconds:60}")
    private long lockTtlSeconds;

    @Value("${redis.cache.ttl-seconds:300}")
    private long cacheTtlSeconds;

    /** Lua script: atomic check-and-release - only the worker that holds the lock can release it */
    private static final String RELEASE_LOCK_SCRIPT =
            "if redis.call('get', KEYS[1]) == ARGV[1] then " +
            "  return redis.call('del', KEYS[1]) " +
            "else " +
            "  return 0 " +
            "end";

    public RedisLockService(RedisTemplate<String, String> redisTemplate, ObjectMapper objectMapper) {
        this.redisTemplate = redisTemplate;
        this.objectMapper = objectMapper;
    }

    /**
     * Acquires distributed lock using SETNX. Returns false if another worker holds the lock.
     */
    public boolean acquireLock(String jobId, String workerId, long ttlSeconds) {
        String key = LOCK_KEY_PREFIX + jobId;
        Boolean acquired = redisTemplate.opsForValue().setIfAbsent(key, workerId, Duration.ofSeconds(ttlSeconds));
        boolean success = Boolean.TRUE.equals(acquired);
        if (success) {
            log.debug("Acquired lock for job {} by worker {}", jobId, workerId);
        }
        return success;
    }

    /**
     * Releases lock. Uses Lua script so only the lock holder (matching workerId) can release.
     */
    public void releaseLock(String jobId, String workerId) {
        String key = LOCK_KEY_PREFIX + jobId;
        DefaultRedisScript<Long> script = new DefaultRedisScript<>(RELEASE_LOCK_SCRIPT, Long.class);
        Long result = redisTemplate.execute(script, List.of(key), workerId);
        if (result != null && result == 1) {
            log.debug("Released lock for job {} by worker {}", jobId, workerId);
        } else {
            log.warn("Could not release lock for job {} - lock may have expired or been held by different worker", jobId);
        }
    }

    /**
     * Renews lock TTL. Call periodically (e.g. every 10s) for long-running jobs to prevent expiry.
     */
    public void renewLock(String jobId, String workerId, long ttlSeconds) {
        String key = LOCK_KEY_PREFIX + jobId;
        String currentValue = redisTemplate.opsForValue().get(key);
        if (workerId.equals(currentValue)) {
            redisTemplate.expire(key, Duration.ofSeconds(ttlSeconds));
            log.debug("Renewed lock for job {} by worker {}", jobId, workerId);
        }
    }

    /** Retrieves job from cache. Returns null on miss or deserialization error. */
    public Job getCachedJob(UUID jobId) {
        String key = CACHE_KEY_PREFIX + jobId;
        String json = redisTemplate.opsForValue().get(key);
        if (json == null) {
            return null;
        }
        try {
            return objectMapper.readValue(json, Job.class);
        } catch (JsonProcessingException e) {
            log.warn("Failed to deserialize cached job {}", jobId, e);
            redisTemplate.delete(key);
            return null;
        }
    }

    /** Caches job with default TTL. Used after DB fetch in getJob. */
    public void cacheJob(Job job) {
        String key = CACHE_KEY_PREFIX + job.getId();
        try {
            String json = objectMapper.writeValueAsString(job);
            redisTemplate.opsForValue().set(key, json, Duration.ofSeconds(cacheTtlSeconds));
        } catch (JsonProcessingException e) {
            log.warn("Failed to serialize job for cache {}", job.getId(), e);
        }
    }

    /** Invalidates cache entry. Call after cancel, retry, or any job state change. */
    public void invalidateJobCache(UUID jobId) {
        redisTemplate.delete(CACHE_KEY_PREFIX + jobId);
        log.debug("Invalidated cache for job {}", jobId);
    }

    public long getLockTtlSeconds() {
        return lockTtlSeconds;
    }
}
