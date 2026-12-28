package com.feathersailab.sync

/**
 * Legacy offline sync & retry manager.
 * Grown organically over several mobile releases without unit tests.
 * Do not break existing caller expectations when refactoring.
 */
class LegacySyncManager(
    private val clockProvider: () -> Long = { SyncServiceLocator.clock() },
    private val idGeneratorProvider: () -> String = { SyncServiceLocator.idGenerator() },
    private val storageProvider: () -> SyncStorage = { SyncServiceLocator.storage },
    private val transportProvider: () -> SyncTransport = { SyncServiceLocator.transport }
) {

    private val queue = mutableListOf<SyncEntry>()
    private val deadLetters = mutableListOf<DeadLetterEntry>()
    private val cancelledInFlight = mutableSetOf<String>()
    private val listeners = mutableListOf<SyncListener>()

    var isPausedForAuth: Boolean = false
        private set

    var consecutiveServerFailures: Int = 0
        private set

    var lastErrorCode: Int? = null
        private set

    init {
        val savedPending = storageProvider().loadPending()
        for (item in savedPending) {
            // Reset crashed IN_FLIGHT entries back to PENDING on cold boot
            if (item.state == EntryState.IN_FLIGHT) {
                item.state = EntryState.PENDING
                item.isRetry = true
            }
            queue.add(item)
        }
        deadLetters.addAll(storageProvider().loadDeadLetters())
    }

    fun addListener(listener: SyncListener) {
        if (!listeners.contains(listener)) {
            listeners.add(listener)
        }
    }

    fun removeListener(listener: SyncListener) {
        listeners.remove(listener)
    }

    fun getPendingEntries(): List<SyncEntry> = queue.map { it.copy() }

    fun getDeadLetterEntries(): List<DeadLetterEntry> = deadLetters.map { it.copy(entry = it.entry.copy()) }

    fun enqueue(
        entityId: String,
        op: MutationOp,
        payload: String?,
        priority: Int = 0
    ): EnqueueResult {
        if (entityId.isBlank()) {
            throw IllegalArgumentException("entityId cannot be blank")
        }

        // Legacy payload normalization quirk:
        // DELETE allows null/blank; CREATE & UPDATE reject null but coerce whitespace to "{}"
        val normalizedPayload = if (op == MutationOp.DELETE) {
            payload
        } else {
            if (payload == null) {
                throw IllegalArgumentException("payload required for $op")
            }
            if (payload.isBlank()) "{}" else payload
        }

        val now = clockProvider()

        // Coalesce PENDING UPDATE for same entityId in-place (keeps createdAt & position, rotates clientMutationId)
        if (op == MutationOp.UPDATE) {
            for (i in queue.indices) {
                val existing = queue[i]
                if (existing.entityId == entityId && existing.op == MutationOp.UPDATE && existing.state == EntryState.PENDING) {
                    existing.payload = normalizedPayload
                    existing.clientMutationId = idGeneratorProvider()
                    existing.attempts = 0
                    existing.isRetry = false
                    existing.nextAttemptAt = 0L
                    storageProvider().savePending(queue)
                    return EnqueueResult.COALESCED
                }
            }
        }

        // Queue capacity check (50 max)
        if (queue.size >= 50) {
            // Evict oldest non-priority (priority <= 0) pending item; never evict priority > 0 or IN_FLIGHT
            var evictIdx = -1
            for (i in queue.indices) {
                if (queue[i].priority <= 0 && queue[i].state == EntryState.PENDING) {
                    evictIdx = i
                    break
                }
            }
            if (evictIdx == -1) {
                return EnqueueResult.REJECTED_FULL
            }
            queue.removeAt(evictIdx)
        }

        val entry = SyncEntry(
            entryId = idGeneratorProvider(),
            clientMutationId = idGeneratorProvider(),
            entityId = entityId,
            op = op,
            payload = normalizedPayload,
            priority = priority,
            createdAt = now
        )
        queue.add(entry)
        storageProvider().savePending(queue)
        return EnqueueResult.ENQUEUED
    }

    fun cancel(entryId: String): Boolean {
        val idx = queue.indexOfFirst { it.entryId == entryId }
        if (idx == -1) return false
        val item = queue[idx]
        return if (item.state == EntryState.PENDING) {
            queue.removeAt(idx)
            storageProvider().savePending(queue)
            true
        } else {
            cancelledInFlight.add(entryId)
            true
        }
    }

    fun onAuthRefreshed() {
        isPausedForAuth = false
        for (item in queue) {
            if (item.state == EntryState.PENDING) {
                item.nextAttemptAt = 0L
            }
        }
        storageProvider().savePending(queue)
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

        var processed = 0
        var synced = 0
        var deduplicated = 0
        var retried = 0
        var deadLettered = 0
        var abortedEarly = false
        var abortReason: String? = null

        val now = clockProvider()
        // Process high-priority items first, preserving FIFO within same priority
        val candidates = queue
            .filter { it.state == EntryState.PENDING && it.nextAttemptAt <= now }
            .sortedByDescending { it.priority }

        for (item in candidates) {
            // Re-check presence in case listener or cancel removed it mid-batch
            if (!queue.any { it.entryId == item.entryId }) continue

            item.state = EntryState.IN_FLIGHT
            storageProvider().savePending(queue)
            processed++

            val req = HttpSyncRequest(
                clientMutationId = item.clientMutationId,
                entityId = item.entityId,
                op = item.op,
                payload = item.payload,
                isRetry = item.isRetry
            )

            val resp: HttpSyncResponse = try {
                transportProvider().send(req)
            } catch (ex: Exception) {
                HttpSyncResponse(statusCode = 0, body = ex.message ?: "NETWORK_ERROR", timedOut = true)
            }

            // If cancelled while in flight, silently drop without firing callbacks
            if (cancelledInFlight.remove(item.entryId)) {
                queue.removeAll { it.entryId == item.entryId }
                storageProvider().savePending(queue)
                continue
            }

            val currentNow = clockProvider()

            if (!resp.timedOut && resp.statusCode in 200..299) {
                queue.removeAll { it.entryId == item.entryId }
                consecutiveServerFailures = 0
                lastErrorCode = null
                storageProvider().savePending(queue)
                synced++
                notifyListeners { it.onItemSynced(item.copy(), false) }
            } else if (!resp.timedOut && resp.statusCode == 409 && resp.body.contains("ALREADY_APPLIED")) {
                // Lost-ACK duplicate safeguard: server already applied this clientMutationId
                queue.removeAll { it.entryId == item.entryId }
                consecutiveServerFailures = 0
                lastErrorCode = null
                storageProvider().savePending(queue)
                synced++
                deduplicated++
                notifyListeners { it.onItemSynced(item.copy(), true) }
            } else if (!resp.timedOut && resp.statusCode == 401) {
                // Auth expired: pause immediately, keep item PENDING without consuming an attempt
                item.state = EntryState.PENDING
                isPausedForAuth = true
                lastErrorCode = 401
                storageProvider().savePending(queue)
                notifyListeners { it.onAuthPaused(item.copy()) }
                abortedEarly = true
                abortReason = "AUTH_401"
                break
            } else if (!resp.timedOut && resp.statusCode == 429) {
                // Rate limited: honor Retry-After uncapped if provided; does NOT count against max retries or server failure streak
                item.state = EntryState.PENDING
                item.isRetry = true
                lastErrorCode = 429
                val delayMs = if (resp.retryAfterSeconds != null && resp.retryAfterSeconds > 0) {
                    resp.retryAfterSeconds * 1000L
                } else {
                    5_000L
                }
                item.nextAttemptAt = currentNow + delayMs
                item.lastError = "HTTP_429"
                storageProvider().savePending(queue)
                retried++
                notifyListeners { it.onItemRetryScheduled(item.copy(), delayMs, 429) }
            } else if (!resp.timedOut && resp.statusCode in 400..499) {
                // Permanent 4xx failure (other than 401, 409 ALREADY_APPLIED, 429)
                // Does NOT increment consecutiveServerFailures; batch continues
                queue.removeAll { it.entryId == item.entryId }
                lastErrorCode = resp.statusCode
                val dl = DeadLetterEntry(
                    entry = item.copy(lastError = "HTTP_${resp.statusCode}"),
                    reason = "CLIENT_ERROR_${resp.statusCode}",
                    failedAt = currentNow
                )
                deadLetters.add(dl)
                storageProvider().savePending(queue)
                storageProvider().saveDeadLetters(deadLetters)
                deadLettered++
                notifyListeners { it.onItemDeadLettered(dl) }
            } else {
                // Timeout, network exception, or 5xx server error
                item.attempts += 1
                item.isRetry = true
                lastErrorCode = if (resp.timedOut) null else resp.statusCode
                consecutiveServerFailures += 1

                // Legacy off-by-one retry policy: MAX_RETRIES = 3 means 1 initial + 3 retries = 4 total attempts
                if (item.attempts > 3) {
                    queue.removeAll { it.entryId == item.entryId }
                    val reason = if (resp.timedOut) "MAX_RETRIES_TIMEOUT" else "MAX_RETRIES_HTTP_${resp.statusCode}"
                    val dl = DeadLetterEntry(
                        entry = item.copy(lastError = reason),
                        reason = reason,
                        failedAt = currentNow
                    )
                    deadLetters.add(dl)
                    storageProvider().savePending(queue)
                    storageProvider().saveDeadLetters(deadLetters)
                    deadLettered++
                    notifyListeners { it.onItemDeadLettered(dl) }
                } else {
                    item.state = EntryState.PENDING
                    val rawDelay = 1_000L * (1L shl (item.attempts - 1))
                    val delayMs = if (rawDelay > 30_000L) 30_000L else rawDelay
                    item.nextAttemptAt = currentNow + delayMs
                    item.lastError = if (resp.timedOut) "TIMEOUT" else "HTTP_${resp.statusCode}"
                    storageProvider().savePending(queue)
                    retried++
                    notifyListeners { it.onItemRetryScheduled(item.copy(), delayMs, lastErrorCode) }
                }

                // Circuit-breaker quirk: abort remaining batch on 2nd consecutive server/timeout failure
                if (consecutiveServerFailures >= 2) {
                    abortedEarly = true
                    abortReason = "CIRCUIT_BREAKER"
                    break
                }
            }
        }

        return SyncBatchSummary(
            processed = processed,
            synced = synced,
            deduplicated = deduplicated,
            retried = retried,
            deadLettered = deadLettered,
            abortedEarly = abortedEarly,
            abortReason = abortReason
        )
    }

    private fun notifyListeners(action: (SyncListener) -> Unit) {
        val snapshot = listeners.toList()
        for (l in snapshot) {
            try {
                action(l)
            } catch (_: Exception) {
                // Swallow buggy UI listener exceptions so sync loop never breaks
            }
        }
    }
}
