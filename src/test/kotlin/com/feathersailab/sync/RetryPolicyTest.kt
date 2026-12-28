package com.feathersailab.sync

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

class RetryPolicyTest {

    private val policy = RetryPolicy(SyncConfig())

    @Test
    fun `isRetryExhausted enforces legacy maxRetries plus initial attempt semantics`() {
        assertFalse(policy.isRetryExhausted(1))
        assertFalse(policy.isRetryExhausted(2))
        assertFalse(policy.isRetryExhausted(3))
        assertTrue(policy.isRetryExhausted(4))
    }

    @Test
    fun `calculateBackoffDelayMs grows exponentially and caps at maxBackoffDelayMs without overflow`() {
        assertEquals(1_000L, policy.calculateBackoffDelayMs(1))
        assertEquals(2_000L, policy.calculateBackoffDelayMs(2))
        assertEquals(4_000L, policy.calculateBackoffDelayMs(3))
        assertEquals(8_000L, policy.calculateBackoffDelayMs(4))
        assertEquals(16_000L, policy.calculateBackoffDelayMs(5))
        assertEquals(30_000L, policy.calculateBackoffDelayMs(6))
        assertEquals(30_000L, policy.calculateBackoffDelayMs(100))
    }

    @Test
    fun `calculateRateLimitDelayMs honors positive Retry-After uncapped and defaults otherwise`() {
        assertEquals(120_000L, policy.calculateRateLimitDelayMs(120L))
        assertEquals(1_000L, policy.calculateRateLimitDelayMs(1L))
        assertEquals(5_000L, policy.calculateRateLimitDelayMs(0L))
        assertEquals(5_000L, policy.calculateRateLimitDelayMs(-10L))
        assertEquals(5_000L, policy.calculateRateLimitDelayMs(null))
    }
}
