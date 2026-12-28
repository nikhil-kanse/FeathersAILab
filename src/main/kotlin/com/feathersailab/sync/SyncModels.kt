package com.feathersailab.sync

enum class MutationOp {
    CREATE,
    UPDATE,
    DELETE
}

enum class EntryState {
    PENDING,
    IN_FLIGHT
}

enum class EnqueueResult {
    ENQUEUED,
    COALESCED,
    REJECTED_FULL
}

data class SyncEntry(
    val entryId: String,
    var clientMutationId: String,
    val entityId: String,
    val op: MutationOp,
    var payload: String?,
    val priority: Int = 0,
    val createdAt: Long,
    var state: EntryState = EntryState.PENDING,
    var attempts: Int = 0,
    var nextAttemptAt: Long = 0L,
    var isRetry: Boolean = false,
    var lastError: String? = null
)

data class DeadLetterEntry(
    val entry: SyncEntry,
    val reason: String,
    val failedAt: Long
)

data class HttpSyncRequest(
    val clientMutationId: String,
    val entityId: String,
    val op: MutationOp,
    val payload: String?,
    val isRetry: Boolean
)

data class HttpSyncResponse(
    val statusCode: Int,
    val body: String = "",
    val retryAfterSeconds: Long? = null,
    val timedOut: Boolean = false
)

data class SyncBatchSummary(
    val processed: Int,
    val synced: Int,
    val deduplicated: Int,
    val retried: Int,
    val deadLettered: Int,
    val abortedEarly: Boolean,
    val abortReason: String? = null
)

interface SyncTransport {
    fun send(request: HttpSyncRequest): HttpSyncResponse
}

interface SyncStorage {
    fun loadPending(): List<SyncEntry>
    fun savePending(entries: List<SyncEntry>)
    fun loadDeadLetters(): List<DeadLetterEntry>
    fun saveDeadLetters(entries: List<DeadLetterEntry>)
}

interface SyncListener {
    fun onItemSynced(entry: SyncEntry, deduplicated: Boolean) {}
    fun onItemRetryScheduled(entry: SyncEntry, delayMs: Long, statusCode: Int?) {}
    fun onItemDeadLettered(deadLetter: DeadLetterEntry) {}
    fun onAuthPaused(entry: SyncEntry) {}
}
