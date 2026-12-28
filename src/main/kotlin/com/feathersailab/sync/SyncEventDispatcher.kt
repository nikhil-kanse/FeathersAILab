package com.feathersailab.sync

/**
 * Manages [SyncListener] subscriptions and dispatches events safely over a snapshot
 * so listener mutations or exceptions never disrupt the sync loop.
 */
internal class SyncEventDispatcher {

    private val listeners = mutableListOf<SyncListener>()

    fun add(listener: SyncListener) {
        if (!listeners.contains(listener)) {
            listeners.add(listener)
        }
    }

    fun remove(listener: SyncListener) {
        listeners.remove(listener)
    }

    fun notifySynced(entry: SyncEntry, deduplicated: Boolean) {
        dispatch { it.onItemSynced(entry.copy(), deduplicated) }
    }

    fun notifyRetryScheduled(entry: SyncEntry, delayMs: Long, statusCode: Int?) {
        dispatch { it.onItemRetryScheduled(entry.copy(), delayMs, statusCode) }
    }

    fun notifyDeadLettered(deadLetter: DeadLetterEntry) {
        dispatch { it.onItemDeadLettered(deadLetter) }
    }

    fun notifyAuthPaused(entry: SyncEntry) {
        dispatch { it.onAuthPaused(entry.copy()) }
    }

    private fun dispatch(action: (SyncListener) -> Unit) {
        val snapshot = listeners.toList()
        for (listener in snapshot) {
            try {
                action(listener)
            } catch (_: Exception) {
                // Swallow listener exceptions so a faulty observer cannot interrupt syncing
            }
        }
    }
}
