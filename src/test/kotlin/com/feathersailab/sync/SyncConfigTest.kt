package com.feathersailab.sync

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test

class SyncConfigTest {

    @Test
    fun `default configuration matches legacy values`() {
        val config = SyncConfig()
        assertEquals(50, config.maxQueueSize)
        assertEquals(3, config.maxRetries)
        assertEquals(1_000L, config.baseBackoffDelayMs)
        assertEquals(30_000L, config.maxBackoffDelayMs)
        assertEquals(5_000L, config.defaultRateLimitDelayMs)
        assertEquals(2, config.circuitBreakerThreshold)
    }

    @Test
    fun `invalid configuration values are rejected`() {
        assertThrows(IllegalArgumentException::class.java) { SyncConfig(maxQueueSize = 0) }
        assertThrows(IllegalArgumentException::class.java) { SyncConfig(maxRetries = -1) }
        assertThrows(IllegalArgumentException::class.java) { SyncConfig(baseBackoffDelayMs = 0L) }
        assertThrows(IllegalArgumentException::class.java) {
            SyncConfig(baseBackoffDelayMs = 5_000L, maxBackoffDelayMs = 1_000L)
        }
        assertThrows(IllegalArgumentException::class.java) { SyncConfig(defaultRateLimitDelayMs = 0L) }
        assertThrows(IllegalArgumentException::class.java) { SyncConfig(circuitBreakerThreshold = 0) }
    }
}
