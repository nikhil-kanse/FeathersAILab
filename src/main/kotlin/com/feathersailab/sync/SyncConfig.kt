package com.feathersailab.sync

/**
 * Configuration for [LegacySyncManager] queue limits, retry backoff, and circuit-breaking.
 * Defaults preserve the original legacy manager behavior.
 */
data class SyncConfig(
    val maxQueueSize: Int = DEFAULT_MAX_QUEUE_SIZE,
    val maxRetries: Int = DEFAULT_MAX_RETRIES,
    val baseBackoffDelayMs: Long = DEFAULT_BASE_BACKOFF_DELAY_MS,
    val maxBackoffDelayMs: Long = DEFAULT_MAX_BACKOFF_DELAY_MS,
    val defaultRateLimitDelayMs: Long = DEFAULT_RATE_LIMIT_DELAY_MS,
    val circuitBreakerThreshold: Int = DEFAULT_CIRCUIT_BREAKER_THRESHOLD
) {
    init {
        require(maxQueueSize > 0) { "maxQueueSize must be positive" }
        require(maxRetries >= 0) { "maxRetries must be non-negative" }
        require(baseBackoffDelayMs > 0L) { "baseBackoffDelayMs must be positive" }
        require(maxBackoffDelayMs >= baseBackoffDelayMs) { "maxBackoffDelayMs must be >= baseBackoffDelayMs" }
        require(defaultRateLimitDelayMs > 0L) { "defaultRateLimitDelayMs must be positive" }
        require(circuitBreakerThreshold > 0) { "circuitBreakerThreshold must be positive" }
    }

    companion object {
        const val DEFAULT_MAX_QUEUE_SIZE = 50
        const val DEFAULT_MAX_RETRIES = 3
        const val DEFAULT_BASE_BACKOFF_DELAY_MS = 1_000L
        const val DEFAULT_MAX_BACKOFF_DELAY_MS = 30_000L
        const val DEFAULT_RATE_LIMIT_DELAY_MS = 5_000L
        const val DEFAULT_CIRCUIT_BREAKER_THRESHOLD = 2
    }
}

internal object SyncAbortReasons {
    const val AUTH_PAUSED = "AUTH_PAUSED"
    const val AUTH_401 = "AUTH_401"
    const val CIRCUIT_BREAKER = "CIRCUIT_BREAKER"
}
