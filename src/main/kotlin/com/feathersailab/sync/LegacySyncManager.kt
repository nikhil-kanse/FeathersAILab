package com.feathersailab.sync

import java.util.UUID

/**
 * Offline sync & retry manager coordinating queue persistence, HTTP transport,
 * retry backoff, rate limiting, auth pausing, circuit breaking, and listener notifications.
 *
 * Supports explicit dependency injection via the primary constructor while preserving
 * the no-arg constructor backed by [SyncServiceLocator] for backward compatibility.
 */
class LegacySyncManager(
    storage: SyncStorage,
    private val transport: SyncTransport,
    private val clock: () -> Long = { System.currentTimeMillis() },
    private val idGenerator: () -> String = { UUID.randomUUID().toString() },
    private val config: SyncConfig = SyncConfig(),
    private val payloadNormalizer: PayloadNormalizer = PayloadNormalizer(),
    private val responseClassifier: SyncResponseClassifier = SyncResponseClassifier(),
    private val retryPolicy: RetryPolicy = RetryPolicy(config)
) {

    constructor() : this(
        storage = ServiceLocatorStorageAdapter,
        transport = ServiceLocatorTransportAdapter,
        clock = { SyncServiceLocator.clock() },
        idGenerator = { SyncServiceLocator.idGenerator() }
    )

    private val queue = SyncQueue(storage = storage, maxQueueSize = config.maxQueueSize)
    private val eventDispatcher = SyncEventDispatcher()

    var isPausedForAuth: Boolean = false
        private set

    var consecutiveServerFailures: Int = 0
        private set

    var lastErrorCode: Int? = null
        private set

    init {
        queue.recoverFromStorage()
    }

    fun addListener(listener: SyncListener) {
        eventDispatcher.add(listener)
    }

    fun removeListener(listener: SyncListener) {
        eventDispatcher.remove(listener)
    }

    fun getPendingEntries(): List<SyncEntry> = queue.pendingSnapshot()

    fun getDeadLetterEntries(): List<DeadLetterEntry> = queue.deadLetterSnapshot()

    fun enqueue(
        entityId: String,
        op: MutationOp,
        payload: String?,
        priority: Int = 0
    ): EnqueueResult {
        payloadNormalizer.validateEntityId(entityId)
        val normalizedPayload = payloadNormalizer.normalize(op, payload)
        val now = clock()
        return queue.enqueue(
            entityId = entityId,
            op = op,
            normalizedPayload = normalizedPayload,
            priority = priority,
            now = now,
            idGenerator = idGenerator
        )
    }

    fun cancel(entryId: String): Boolean = queue.cancel(entryId)

    fun onAuthRefreshed() {
        isPausedForAuth = false
        queue.resetPendingBackoff()
    }

    fun syncNow(): SyncBatchSummary {
        if (isPausedForAuth) {
            return SyncBatchSummary(
                processed = 0,
                synced = 0,
                deduplicated = 0,
                retried = 0,
                deadLettered = 0,
                abortedEarly = true,
                abortReason = SyncAbortReasons.AUTH_PAUSED
            )
        }

        val batch = BatchAccumulator()
        val candidates = queue.selectReadyCandidates(now = clock())

        for (item in candidates) {
            if (!queue.contains(item.entryId)) continue

            queue.markInFlight(item)
            batch.processed++

            val response = sendSafely(item)

            if (queue.consumeInFlightCancellation(item.entryId)) {
                continue
            }

            val currentNow = clock()
            val outcome = responseClassifier.classify(response)
            if (handleOutcome(item, outcome, currentNow, batch)) {
                break
            }
        }

        return batch.toSummary()
    }

    private fun sendSafely(item: SyncEntry): HttpSyncResponse {
        val request = HttpSyncRequest(
            clientMutationId = item.clientMutationId,
            entityId = item.entityId,
            op = item.op,
            payload = item.payload,
            isRetry = item.isRetry
        )
        return try {
            transport.send(request)
        } catch (ex: Exception) {
            HttpSyncResponse(
                statusCode = 0,
                body = ex.message ?: DEFAULT_NETWORK_ERROR,
                timedOut = true
            )
        }
    }

    /**
     * Handles a classified [SyncOutcome] and returns `true` if the current sync batch should abort early.
     */
    private fun handleOutcome(
        item: SyncEntry,
        outcome: SyncOutcome,
        currentNow: Long,
        batch: BatchAccumulator
    ): Boolean = when (outcome) {
        SyncOutcome.Succeeded -> {
            handleSuccess(item, deduplicated = false, batch = batch)
            false
        }

        SyncOutcome.Deduplicated -> {
            handleSuccess(item, deduplicated = true, batch = batch)
            false
        }

        SyncOutcome.AuthExpired -> {
            handleAuthExpired(item, batch)
            true
        }

        is SyncOutcome.RateLimited -> {
            handleRateLimited(item, outcome.retryAfterSeconds, currentNow, batch)
            false
        }

        is SyncOutcome.PermanentClientError -> {
            handlePermanentClientError(item, outcome.statusCode, currentNow, batch)
            false
        }

        is SyncOutcome.TransientFailure -> {
            handleTransientFailure(item, outcome, currentNow, batch)
        }
    }

    private fun handleSuccess(item: SyncEntry, deduplicated: Boolean, batch: BatchAccumulator) {
        consecutiveServerFailures = 0
        lastErrorCode = null
        queue.removeCompleted(item.entryId)
        batch.synced++
        if (deduplicated) {
            batch.deduplicated++
        }
        eventDispatcher.notifySynced(item, deduplicated)
    }

    private fun handleAuthExpired(item: SyncEntry, batch: BatchAccumulator) {
        item.state = EntryState.PENDING
        isPausedForAuth = true
        lastErrorCode = HTTP_UNAUTHORIZED
        queue.persistPending()
        eventDispatcher.notifyAuthPaused(item)
        batch.abort(SyncAbortReasons.AUTH_401)
    }

    private fun handleRateLimited(
        item: SyncEntry,
        retryAfterSeconds: Long?,
        currentNow: Long,
        batch: BatchAccumulator
    ) {
        item.state = EntryState.PENDING
        item.isRetry = true
        lastErrorCode = HTTP_TOO_MANY_REQUESTS
        val delayMs = retryPolicy.calculateRateLimitDelayMs(retryAfterSeconds)
        item.nextAttemptAt = currentNow + delayMs
        item.lastError = "HTTP_$HTTP_TOO_MANY_REQUESTS"
        queue.persistPending()
        batch.retried++
        eventDispatcher.notifyRetryScheduled(item, delayMs, HTTP_TOO_MANY_REQUESTS)
    }

    private fun handlePermanentClientError(
        item: SyncEntry,
        statusCode: Int,
        currentNow: Long,
        batch: BatchAccumulator
    ) {
        lastErrorCode = statusCode
        val deadLetter = queue.moveToDeadLetter(
            entry = item,
            entryLastError = "HTTP_$statusCode",
            reason = "CLIENT_ERROR_$statusCode",
            failedAt = currentNow
        )
        batch.deadLettered++
        eventDispatcher.notifyDeadLettered(deadLetter)
    }

    private fun handleTransientFailure(
        item: SyncEntry,
        outcome: SyncOutcome.TransientFailure,
        currentNow: Long,
        batch: BatchAccumulator
    ): Boolean {
        item.attempts += 1
        item.isRetry = true
        lastErrorCode = if (outcome.timedOut) null else outcome.statusCode
        consecutiveServerFailures += 1

        if (retryPolicy.isRetryExhausted(item.attempts)) {
            val reason = if (outcome.timedOut) {
                "MAX_RETRIES_TIMEOUT"
            } else {
                "MAX_RETRIES_HTTP_${outcome.statusCode}"
            }
            val deadLetter = queue.moveToDeadLetter(
                entry = item,
                entryLastError = reason,
                reason = reason,
                failedAt = currentNow
            )
            batch.deadLettered++
            eventDispatcher.notifyDeadLettered(deadLetter)
        } else {
            item.state = EntryState.PENDING
            val delayMs = retryPolicy.calculateBackoffDelayMs(item.attempts)
            item.nextAttemptAt = currentNow + delayMs
            item.lastError = if (outcome.timedOut) "TIMEOUT" else "HTTP_${outcome.statusCode}"
            queue.persistPending()
            batch.retried++
            eventDispatcher.notifyRetryScheduled(item, delayMs, lastErrorCode)
        }

        if (consecutiveServerFailures >= config.circuitBreakerThreshold) {
            batch.abort(SyncAbortReasons.CIRCUIT_BREAKER)
            return true
        }
        return false
    }

    private class BatchAccumulator {
        var processed: Int = 0
        var synced: Int = 0
        var deduplicated: Int = 0
        var retried: Int = 0
        var deadLettered: Int = 0
        var abortedEarly: Boolean = false
        var abortReason: String? = null

        fun abort(reason: String) {
            abortedEarly = true
            abortReason = reason
        }

        fun toSummary(): SyncBatchSummary = SyncBatchSummary(
            processed = processed,
            synced = synced,
            deduplicated = deduplicated,
            retried = retried,
            deadLettered = deadLettered,
            abortedEarly = abortedEarly,
            abortReason = abortReason
        )
    }

    private object ServiceLocatorStorageAdapter : SyncStorage {
        override fun loadPending(): List<SyncEntry> = SyncServiceLocator.storage.loadPending()
        override fun savePending(entries: List<SyncEntry>) = SyncServiceLocator.storage.savePending(entries)
        override fun loadDeadLetters(): List<DeadLetterEntry> = SyncServiceLocator.storage.loadDeadLetters()
        override fun saveDeadLetters(entries: List<DeadLetterEntry>) =
            SyncServiceLocator.storage.saveDeadLetters(entries)
    }

    private object ServiceLocatorTransportAdapter : SyncTransport {
        override fun send(request: HttpSyncRequest): HttpSyncResponse =
            SyncServiceLocator.transport.send(request)
    }

    companion object {
        private const val HTTP_UNAUTHORIZED = 401
        private const val HTTP_TOO_MANY_REQUESTS = 429
        private const val DEFAULT_NETWORK_ERROR = "NETWORK_ERROR"
    }
}
