package com.feathersailab.sync

/**
 * Manages the pending sync queue, dead-letter store, in-flight cancellations, and persistence.
 */
internal class SyncQueue(
    private val storage: SyncStorage,
    private val maxQueueSize: Int
) {
    private val pending = mutableListOf<SyncEntry>()
    private val deadLetters = mutableListOf<DeadLetterEntry>()
    private val cancelledInFlight = mutableSetOf<String>()

    fun recoverFromStorage() {
        val savedPending = storage.loadPending()
        for (item in savedPending) {
            if (item.state == EntryState.IN_FLIGHT) {
                item.state = EntryState.PENDING
                item.isRetry = true
            }
            pending.add(item)
        }
        deadLetters.addAll(storage.loadDeadLetters())
    }

    fun pendingSnapshot(): List<SyncEntry> = pending.map { it.copy() }

    fun deadLetterSnapshot(): List<DeadLetterEntry> =
        deadLetters.map { it.copy(entry = it.entry.copy()) }

    fun enqueue(
        entityId: String,
        op: MutationOp,
        normalizedPayload: String?,
        priority: Int,
        now: Long,
        idGenerator: () -> String
    ): EnqueueResult {
        if (op == MutationOp.UPDATE && coalescePendingUpdate(entityId, normalizedPayload, idGenerator)) {
            return EnqueueResult.COALESCED
        }

        if (pending.size >= maxQueueSize && !evictOldestLowPriorityPending()) {
            return EnqueueResult.REJECTED_FULL
        }

        val entry = SyncEntry(
            entryId = idGenerator(),
            clientMutationId = idGenerator(),
            entityId = entityId,
            op = op,
            payload = normalizedPayload,
            priority = priority,
            createdAt = now
        )
        pending.add(entry)
        persistPending()
        return EnqueueResult.ENQUEUED
    }

    fun cancel(entryId: String): Boolean {
        val index = pending.indexOfFirst { it.entryId == entryId }
        if (index == -1) return false

        val item = pending[index]
        return if (item.state == EntryState.PENDING) {
            pending.removeAt(index)
            persistPending()
            true
        } else {
            cancelledInFlight.add(entryId)
            true
        }
    }

    fun resetPendingBackoff() {
        for (item in pending) {
            if (item.state == EntryState.PENDING) {
                item.nextAttemptAt = 0L
            }
        }
        persistPending()
    }

    fun selectReadyCandidates(now: Long): List<SyncEntry> = pending
        .filter { it.state == EntryState.PENDING && it.nextAttemptAt <= now }
        .sortedByDescending { it.priority }

    fun contains(entryId: String): Boolean = pending.any { it.entryId == entryId }

    fun markInFlight(entry: SyncEntry) {
        entry.state = EntryState.IN_FLIGHT
        persistPending()
    }

    fun consumeInFlightCancellation(entryId: String): Boolean {
        if (!cancelledInFlight.remove(entryId)) return false
        pending.removeAll { it.entryId == entryId }
        persistPending()
        return true
    }

    fun removeCompleted(entryId: String) {
        pending.removeAll { it.entryId == entryId }
        persistPending()
    }

    fun persistPending() {
        storage.savePending(pending)
    }

    fun moveToDeadLetter(
        entry: SyncEntry,
        entryLastError: String,
        reason: String,
        failedAt: Long
    ): DeadLetterEntry {
        pending.removeAll { it.entryId == entry.entryId }
        val deadLetter = DeadLetterEntry(
            entry = entry.copy(lastError = entryLastError),
            reason = reason,
            failedAt = failedAt
        )
        deadLetters.add(deadLetter)
        storage.savePending(pending)
        storage.saveDeadLetters(deadLetters)
        return deadLetter
    }

    private fun coalescePendingUpdate(
        entityId: String,
        normalizedPayload: String?,
        idGenerator: () -> String
    ): Boolean {
        val existing = pending.firstOrNull {
            it.entityId == entityId && it.op == MutationOp.UPDATE && it.state == EntryState.PENDING
        } ?: return false

        existing.payload = normalizedPayload
        existing.clientMutationId = idGenerator()
        existing.attempts = 0
        existing.isRetry = false
        existing.nextAttemptAt = 0L
        persistPending()
        return true
    }

    private fun evictOldestLowPriorityPending(): Boolean {
        val evictIndex = pending.indexOfFirst {
            it.priority <= 0 && it.state == EntryState.PENDING
        }
        if (evictIndex == -1) return false
        pending.removeAt(evictIndex)
        return true
    }
}
