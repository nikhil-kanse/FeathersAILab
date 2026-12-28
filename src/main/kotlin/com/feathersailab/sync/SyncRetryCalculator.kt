package com.feathersailab.sync

/**
 * Encapsulates legacy retry limits and backoff delay math.
 * Preserves exact 6-bit shift semantics (`1L shl (attempts - 1)`) and 30s cap,
 * plus uncapped Retry-After handling for HTTP 429.
 */
internal object SyncRetryCalculator {
    const val MAX_RETRIES = 3
    const val BASE_BACKOFF_MS = 1_000L
    const val MAX_BACKOFF_MS = 30_000L
    const val DEFAULT_RATE_LIMIT_DELAY_MS = 5_000L

    fun isRetryExhausted(attempts: Int): Boolean = attempts > MAX_RETRIES

    fun transientBackoffDelayMs(attempts: Int): Long {
        val rawDelay = BASE_BACKOFF_MS * (1L shl (attempts - 1))
        return if (rawDelay > MAX_BACKOFF_MS) MAX_BACKOFF_MS else rawDelay
    }

    fun rateLimitDelayMs(retryAfterSeconds: Long?): Long {
        return if (retryAfterSeconds != null && retryAfterSeconds > 0) {
            retryAfterSeconds * 1_000L
        } else {
            DEFAULT_RATE_LIMIT_DELAY_MS
        }
    }
}
