package com.feathersailab.sync

/**
 * Classified result of sending a single sync mutation over [SyncTransport].
 */
sealed interface SyncOutcome {
    data object Succeeded : SyncOutcome
    data object Deduplicated : SyncOutcome
    data object AuthExpired : SyncOutcome
    data class RateLimited(val retryAfterSeconds: Long?) : SyncOutcome
    data class PermanentClientError(val statusCode: Int) : SyncOutcome
    data class TransientFailure(val statusCode: Int?, val timedOut: Boolean) : SyncOutcome
}

/**
 * Maps raw [HttpSyncResponse] instances into explicit domain [SyncOutcome] values.
 */
class SyncResponseClassifier {

    fun classify(response: HttpSyncResponse): SyncOutcome = when {
        response.timedOut -> SyncOutcome.TransientFailure(statusCode = null, timedOut = true)
        response.statusCode in HTTP_SUCCESS_RANGE -> SyncOutcome.Succeeded
        response.statusCode == HTTP_CONFLICT && response.body.contains(ALREADY_APPLIED_MARKER) ->
            SyncOutcome.Deduplicated
        response.statusCode == HTTP_UNAUTHORIZED -> SyncOutcome.AuthExpired
        response.statusCode == HTTP_TOO_MANY_REQUESTS ->
            SyncOutcome.RateLimited(retryAfterSeconds = response.retryAfterSeconds)
        response.statusCode in HTTP_CLIENT_ERROR_RANGE ->
            SyncOutcome.PermanentClientError(statusCode = response.statusCode)
        else -> SyncOutcome.TransientFailure(statusCode = response.statusCode, timedOut = false)
    }

    companion object {
        private val HTTP_SUCCESS_RANGE = 200..299
        private val HTTP_CLIENT_ERROR_RANGE = 400..499
        private const val HTTP_UNAUTHORIZED = 401
        private const val HTTP_CONFLICT = 409
        private const val HTTP_TOO_MANY_REQUESTS = 429
        const val ALREADY_APPLIED_MARKER = "ALREADY_APPLIED"
    }
}
