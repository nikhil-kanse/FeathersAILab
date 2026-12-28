package com.feathersailab.sync

/**
 * Offline sync & retry manager refactored under locked characterization tests.
 * Preserves full backward compatibility with [SyncServiceLocator] defaults and all
 * pinned legacy semantics.
 */
class LegacySyncManager(
    private val clockProvider: () -> Long = { SyncServiceLocator.clock() },
    private val idGeneratorProvider: () -> String = { SyncServiceLocator.idGenerator() },
    private val storageProvider: () -> SyncStorage = { SyncServiceLocator.storage },
    private val transportProvider: () -> SyncTransport = { SyncServiceLocator.transport }
) {
    private val store = SyncQueueStore(storageProvider, idGeneratorProvider)
    private val listeners = SyncListenerRegistry()

    var isPausedForAuth: Boolean = false
        private set

    var consecutiveServerFailures: Int = 0
        private set

    var lastErrorCode: Int? = null
        private set

    fun addListener(listener: SyncListener) = listeners.add(listener)

    fun removeListener(listener: SyncListener) = listeners.remove(listener)

    fun getPendingEntries(): List<SyncEntry> = store.pendingSnapshots()

    fun getDeadLetterEntries(): List<DeadLetterEntry> = store.deadLetterSnapshots()

    fun enqueue(
        entityId: String,
        op: MutationOp,
        payload: String?,
        priority: Int = 0
    ): EnqueueResult {
        SyncPayloadPolicy.validateEntityId(entityId)
        val normalizedPayload = SyncPayloadPolicy.normalizePayload(op, payload)
        return store.enqueue(entityId, op, normalizedPayload, priority, clockProvider())
    }

    fun cancel(entryId: String): Boolean = store.cancel(entryId)

    fun onAuthRefreshed() {
        isPausedForAuth = false
        store.resetPendingBackoff()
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
                abortReason = "AUTH_PAUSED"
            )
        }

        val stats = BatchCounters()
        val candidates = store.dueCandidates(clockProvider())

        for (item in candidates) {
            if (!store.contains(item.entryId)) continue

            store.markInFlight(item)
            stats.processed++

            val response = dispatchRequest(item)

            // Cancellation check MUST precede response classification
            if (store.consumeInFlightCancellation(item.entryId)) {
                continue
            }

            val shouldAbort = handleOutcome(item, SyncResponseOutcome.classify(response), clockProvider(), stats)
            if (shouldAbort) break
        }

        return stats.toSummary()
    }

    private fun dispatchRequest(item: SyncEntry): HttpSyncResponse {
        val request = HttpSyncRequest(
            clientMutationId = item.clientMutationId,
            entityId = item.entityId,
            op = item.op,
            payload = item.payload,
            isRetry = item.isRetry
        )
        return try {
            transportProvider().send(request)
        } catch (ex: Exception) {
            HttpSyncResponse(statusCode = 0, body = ex.message ?: "NETWORK_ERROR", timedOut = true)
        }
    }

    private fun handleOutcome(
        item: SyncEntry,
        outcome: SyncResponseOutcome,
        currentNow: Long,
        stats: BatchCounters
    ): Boolean {
        when (outcome) {
            SyncResponseOutcome.Succeeded -> {
                completeSuccess(item, deduplicated = false, stats = stats)
            }
            SyncResponseOutcome.Deduplicated -> {
                completeSuccess(item, deduplicated = true, stats = stats)
            }
            SyncResponseOutcome.AuthExpired -> {
                item.state = EntryState.PENDING
                isPausedForAuth = true
                lastErrorCode = 401
                store.persistPending()
                listeners.notifyAll { it.onAuthPaused(item.copy()) }
                stats.abort("AUTH_401")
                return true
            }
            is SyncResponseOutcome.RateLimited -> {
                item.state = EntryState.PENDING
                item.isRetry = true
                lastErrorCode = 429
                val delayMs = SyncRetryCalculator.rateLimitDelayMs(outcome.retryAfterSeconds)
                item.nextAttemptAt = currentNow + delayMs
                item.lastError = "HTTP_429"
                store.persistPending()
                stats.retried++
                listeners.notifyAll { it.onItemRetryScheduled(item.copy(), delayMs, 429) }
            }
            is SyncResponseOutcome.PermanentClientError -> {
                lastErrorCode = outcome.statusCode
                val dl = store.moveToDeadLetter(
                    item = item,
                    reason = "CLIENT_ERROR_${outcome.statusCode}",
                    lastError = "HTTP_${outcome.statusCode}",
                    failedAt = currentNow
                )
                stats.deadLettered++
                listeners.notifyAll { it.onItemDeadLettered(dl) }
            }
            is SyncResponseOutcome.TransientFailure -> {
                return handleTransientFailure(item, outcome, currentNow, stats)
            }
        }
        return false
    }

    private fun completeSuccess(item: SyncEntry, deduplicated: Boolean, stats: BatchCounters) {
        consecutiveServerFailures = 0
        lastErrorCode = null
        store.removePending(item.entryId)
        stats.synced++
        if (deduplicated) stats.deduplicated++
        listeners.notifyAll { it.onItemSynced(item.copy(), deduplicated) }
    }

    private fun handleTransientFailure(
        item: SyncEntry,
        failure: SyncResponseOutcome.TransientFailure,
        currentNow: Long,
        stats: BatchCounters
    ): Boolean {
        item.attempts += 1
        item.isRetry = true
        lastErrorCode = if (failure.timedOut) null else failure.statusCode
        consecutiveServerFailures += 1

        if (SyncRetryCalculator.isRetryExhausted(item.attempts)) {
            val reason = if (failure.timedOut) "MAX_RETRIES_TIMEOUT" else "MAX_RETRIES_HTTP_${failure.statusCode}"
            val dl = store.moveToDeadLetter(
                item = item,
                reason = reason,
                lastError = reason,
                failedAt = currentNow
            )
            stats.deadLettered++
            listeners.notifyAll { it.onItemDeadLettered(dl) }
        } else {
            item.state = EntryState.PENDING
            val delayMs = SyncRetryCalculator.transientBackoffDelayMs(item.attempts)
            item.nextAttemptAt = currentNow + delayMs
            item.lastError = if (failure.timedOut) "TIMEOUT" else "HTTP_${failure.statusCode}"
            store.persistPending()
            stats.retried++
            // Preserve legacy per-listener property read of lastErrorCode
            listeners.notifyAll { it.onItemRetryScheduled(item.copy(), delayMs, lastErrorCode) }
        }

        if (consecutiveServerFailures >= CIRCUIT_BREAKER_THRESHOLD) {
            stats.abort("CIRCUIT_BREAKER")
            return true
        }
        return false
    }

    private class BatchCounters {
        var processed = 0
        var synced = 0
        var deduplicated = 0
        var retried = 0
        var deadLettered = 0
        var abortedEarly = false
        var abortReason: String? = null

        fun abort(reason: String) {
            abortedEarly = true
            abortReason = reason
        }

        fun toSummary() = SyncBatchSummary(
            processed = processed,
            synced = synced,
            deduplicated = deduplicated,
            retried = retried,
            deadLettered = deadLettered,
            abortedEarly = abortedEarly,
            abortReason = abortReason
        )
    }

    companion object {
        private const val CIRCUIT_BREAKER_THRESHOLD = 2
    }
}
