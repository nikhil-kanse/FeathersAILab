package com.feathersailab.sync

/**
 * Owns mutable pending queue, dead-letter list, in-flight cancellation tracking,
 * cold-boot recovery, coalescing, capacity eviction, and storage persistence.
 */
internal class SyncQueueStore(
    private val storageProvider: () -> SyncStorage,
    private val idGeneratorProvider: () -> String
) {
    companion object {
        const val MAX_QUEUE_SIZE = 50
    }

    private val queue = mutableListOf<SyncEntry>()
    private val deadLetters = mutableListOf<DeadLetterEntry>()
    private val cancelledInFlight = mutableSetOf<String>()

    init {
        val savedPending = storageProvider().loadPending()
        for (item in savedPending) {
            if (item.state == EntryState.IN_FLIGHT) {
                item.state = EntryState.PENDING
                item.isRetry = true
            }
            queue.add(item)
        }
        deadLetters.addAll(storageProvider().loadDeadLetters())
    }

    fun pendingSnapshots(): List<SyncEntry> = queue.map { it.copy() }

    fun deadLetterSnapshots(): List<DeadLetterEntry> =
        deadLetters.map { it.copy(entry = it.entry.copy()) }

    fun enqueue(
        entityId: String,
        op: MutationOp,
        normalizedPayload: String?,
        priority: Int,
        now: Long
    ): EnqueueResult {
        if (op == MutationOp.UPDATE && tryCoalescePendingUpdate(entityId, normalizedPayload)) {
            return EnqueueResult.COALESCED
        }

        if (queue.size >= MAX_QUEUE_SIZE && !evictOldestEvictable()) {
            return EnqueueResult.REJECTED_FULL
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
        persistPending()
        return EnqueueResult.ENQUEUED
    }

    fun cancel(entryId: String): Boolean {
        val idx = queue.indexOfFirst { it.entryId == entryId }
        if (idx == -1) return false
        val item = queue[idx]
        return if (item.state == EntryState.PENDING) {
            queue.removeAt(idx)
            persistPending()
            true
        } else {
            cancelledInFlight.add(entryId)
            true
        }
    }

    fun resetPendingBackoff() {
        for (item in queue) {
            if (item.state == EntryState.PENDING) {
                item.nextAttemptAt = 0L
            }
        }
        persistPending()
    }

    /** Returns live [SyncEntry] references eligible at [now], highest priority first, FIFO within ties. */
    fun dueCandidates(now: Long): List<SyncEntry> =
        queue
            .filter { it.state == EntryState.PENDING && it.nextAttemptAt <= now }
            .sortedByDescending { it.priority }

    fun contains(entryId: String): Boolean = queue.any { it.entryId == entryId }

    fun markInFlight(item: SyncEntry) {
        item.state = EntryState.IN_FLIGHT
        persistPending()
    }

    fun consumeInFlightCancellation(entryId: String): Boolean {
        if (!cancelledInFlight.remove(entryId)) return false
        queue.removeAll { it.entryId == entryId }
        persistPending()
        return true
    }

    fun removePending(entryId: String) {
        queue.removeAll { it.entryId == entryId }
        persistPending()
    }

    fun moveToDeadLetter(item: SyncEntry, reason: String, lastError: String, failedAt: Long): DeadLetterEntry {
        queue.removeAll { it.entryId == item.entryId }
        val dl = DeadLetterEntry(
            entry = item.copy(lastError = lastError),
            reason = reason,
            failedAt = failedAt
        )
        deadLetters.add(dl)
        persistPending()
        storageProvider().saveDeadLetters(deadLetters)
        return dl
    }

    fun persistPending() {
        storageProvider().savePending(queue)
    }

    private fun tryCoalescePendingUpdate(entityId: String, normalizedPayload: String?): Boolean {
        for (existing in queue) {
            if (existing.entityId == entityId && existing.op == MutationOp.UPDATE && existing.state == EntryState.PENDING) {
                existing.payload = normalizedPayload
                existing.clientMutationId = idGeneratorProvider()
                existing.attempts = 0
                existing.isRetry = false
                existing.nextAttemptAt = 0L
                persistPending()
                return true
            }
        }
        return false
    }

    private fun evictOldestEvictable(): Boolean {
        val evictIdx = queue.indexOfFirst { it.priority <= 0 && it.state == EntryState.PENDING }
        if (evictIdx == -1) return false
        queue.removeAt(evictIdx)
        return true
    }
}
