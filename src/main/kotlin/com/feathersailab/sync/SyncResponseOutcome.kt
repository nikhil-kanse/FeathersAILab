package com.feathersailab.sync

internal sealed class SyncResponseOutcome {
    data object Succeeded : SyncResponseOutcome()
    data object Deduplicated : SyncResponseOutcome()
    data object AuthExpired : SyncResponseOutcome()
    data class RateLimited(val retryAfterSeconds: Long?) : SyncResponseOutcome()
    data class PermanentClientError(val statusCode: Int) : SyncResponseOutcome()
    data class TransientFailure(val statusCode: Int, val timedOut: Boolean) : SyncResponseOutcome()

    companion object {
        private const val ALREADY_APPLIED_MARKER = "ALREADY_APPLIED"

        fun classify(response: HttpSyncResponse): SyncResponseOutcome = when {
            !response.timedOut && response.statusCode in 200..299 -> Succeeded
            !response.timedOut && response.statusCode == 409 && response.body.contains(ALREADY_APPLIED_MARKER) -> Deduplicated
            !response.timedOut && response.statusCode == 401 -> AuthExpired
            !response.timedOut && response.statusCode == 429 -> RateLimited(response.retryAfterSeconds)
            !response.timedOut && response.statusCode in 400..499 -> PermanentClientError(response.statusCode)
            else -> TransientFailure(response.statusCode, response.timedOut)
        }
    }
}
