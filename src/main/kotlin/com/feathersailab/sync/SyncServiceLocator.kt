package com.feathersailab.sync

import java.util.UUID

/**
 * Legacy global service locator used throughout the app.
 * Tightly couples LegacySyncManager to mutable global singletons.
 */
object SyncServiceLocator {
    var clock: () -> Long = { System.currentTimeMillis() }
    var idGenerator: () -> String = { UUID.randomUUID().toString() }
    var storage: SyncStorage = InMemoryLegacyStorage()
    var transport: SyncTransport = DefaultStubTransport()

    fun resetDefaults() {
        clock = { System.currentTimeMillis() }
        idGenerator = { UUID.randomUUID().toString() }
        storage = InMemoryLegacyStorage()
        transport = DefaultStubTransport()
    }
}

class InMemoryLegacyStorage : SyncStorage {
    private var pending: List<SyncEntry> = emptyList()
    private var dead: List<DeadLetterEntry> = emptyList()

    override fun loadPending(): List<SyncEntry> = pending.map { it.copy() }
    override fun savePending(entries: List<SyncEntry>) {
        pending = entries.map { it.copy() }
    }

    override fun loadDeadLetters(): List<DeadLetterEntry> = dead.map { it.copy(entry = it.entry.copy()) }
    override fun saveDeadLetters(entries: List<DeadLetterEntry>) {
        dead = entries.map { it.copy(entry = it.entry.copy()) }
    }
}

class DefaultStubTransport : SyncTransport {
    override fun send(request: HttpSyncRequest): HttpSyncResponse {
        return HttpSyncResponse(statusCode = 200, body = "OK")
    }
}
