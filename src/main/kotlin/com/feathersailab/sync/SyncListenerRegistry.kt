package com.feathersailab.sync

/**
 * Manages deduplicated [SyncListener] registration and snapshot-safe, exception-isolated dispatch.
 */
internal class SyncListenerRegistry {
    private val listeners = mutableListOf<SyncListener>()

    fun add(listener: SyncListener) {
        if (!listeners.contains(listener)) {
            listeners.add(listener)
        }
    }

    fun remove(listener: SyncListener) {
        listeners.remove(listener)
    }

    fun notifyAll(action: (SyncListener) -> Unit) {
        val snapshot = listeners.toList()
        for (listener in snapshot) {
            try {
                action(listener)
            } catch (_: Exception) {
                // Swallow buggy UI listener exceptions so the sync loop never breaks
            }
        }
    }
}
