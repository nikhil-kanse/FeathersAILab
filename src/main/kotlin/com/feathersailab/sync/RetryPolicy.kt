package com.feathersailab.sync

/**
 * Encapsulates retry caps, exponential backoff, and rate-limit delay rules.
 */
class RetryPolicy(
    private val config: SyncConfig = SyncConfig()
) {

    /**
     * Legacy retry semantics: [SyncConfig.maxRetries] retries in addition to the initial attempt,
     * meaning an item is exhausted only when `attempts > maxRetries` (e.g., 4th failure when `maxRetries == 3`).
     */
    fun isRetryExhausted(attempts: Int): Boolean = attempts > config.maxRetries

    /**
     * Exponential backoff starting at [SyncConfig.baseBackoffDelayMs] and capped at [SyncConfig.maxBackoffDelayMs].
     */
    fun calculateBackoffDelayMs(attempts: Int): Long {
        var delay = config.baseBackoffDelayMs
        repeat((attempts - 1).coerceAtLeast(0)) {
            if (delay >= config.maxBackoffDelayMs) {
                return config.maxBackoffDelayMs
            }
            delay = if (delay > config.maxBackoffDelayMs / 2) {
                config.maxBackoffDelayMs
            } else {
                delay * 2
            }
        }
        return delay.coerceAtMost(config.maxBackoffDelayMs)
    }

    /**
     * Computes delay for HTTP 429 responses.
     * Honors positive `Retry-After` values uncapped; falls back to [SyncConfig.defaultRateLimitDelayMs].
     */
    fun calculateRateLimitDelayMs(retryAfterSeconds: Long?): Long =
        if (retryAfterSeconds != null && retryAfterSeconds > 0L) {
            retryAfterSeconds * MILLIS_PER_SECOND
        } else {
            config.defaultRateLimitDelayMs
        }

    companion object {
        private const val MILLIS_PER_SECOND = 1_000L
    }
}
