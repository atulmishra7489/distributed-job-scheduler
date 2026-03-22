package com.jobscheduler.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Duration;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class RedisLockServiceTest {

    @Mock
    private RedisTemplate<String, String> redisTemplate;

    @Mock
    private ValueOperations<String, String> valueOperations;

    private RedisLockService redisLockService;

    @BeforeEach
    void setUp() {
        redisLockService = new RedisLockService(redisTemplate, new com.fasterxml.jackson.databind.ObjectMapper());
        ReflectionTestUtils.setField(redisLockService, "lockTtlSeconds", 60L);
        ReflectionTestUtils.setField(redisLockService, "cacheTtlSeconds", 300L);
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
    }

    @Test
    void acquireLock_success_returnsTrue() {
        when(valueOperations.setIfAbsent(anyString(), anyString(), any(Duration.class)))
                .thenReturn(true);

        boolean result = redisLockService.acquireLock("job-123", "worker-1", 60);

        assertThat(result).isTrue();
        verify(valueOperations).setIfAbsent(eq("job:lock:job-123"), eq("worker-1"), any(Duration.class));
    }

    @Test
    void acquireLock_failure_returnsFalse() {
        when(valueOperations.setIfAbsent(anyString(), anyString(), any(Duration.class)))
                .thenReturn(false);

        boolean result = redisLockService.acquireLock("job-123", "worker-1", 60);

        assertThat(result).isFalse();
    }

    @Test
    void releaseLock_callsLuaScript() {
        when(redisTemplate.execute(any(), anyList(), any())).thenReturn(1L);

        redisLockService.releaseLock("job-123", "worker-1");

        verify(redisTemplate).execute(any(), eq(java.util.List.of("job:lock:job-123")), eq("worker-1"));
    }

    @Test
    void getCachedJob_missing_returnsNull() {
        when(valueOperations.get("job:cache:00000000-0000-0000-0000-000000000001")).thenReturn(null);

        var result = redisLockService.getCachedJob(java.util.UUID.fromString("00000000-0000-0000-0000-000000000001"));

        assertThat(result).isNull();
    }

    @Test
    void invalidateJobCache_deletesKey() {
        redisLockService.invalidateJobCache(java.util.UUID.fromString("00000000-0000-0000-0000-000000000001"));

        verify(redisTemplate).delete("job:cache:00000000-0000-0000-0000-000000000001");
    }
}
