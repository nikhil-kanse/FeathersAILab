package com.feathersailab.sync

import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test

class LegacySyncManagerTest {

    private var now: Long = 10_000L
    private var nextId: Int = 1
    private lateinit var storage: InMemoryLegacyStorage
    private lateinit var transport: ScriptedTransport

    @BeforeEach
    fun setUp() {
        now = 10_000L
        nextId = 1
        storage = InMemoryLegacyStorage()
        transport = ScriptedTransport()
        SyncServiceLocator.resetDefaults()
    }

    @AfterEach
    fun tearDown() {
        SyncServiceLocator.resetDefaults()
    }

    private fun createManager(
        storage: SyncStorage = this.storage,
        transport: SyncTransport = this.transport,
        config: SyncConfig = SyncConfig()
    ): LegacySyncManager = LegacySyncManager(
        storage = storage,
        transport = transport,
        clock = { now },
        idGenerator = { "id-${nextId++}" },
        config = config
    )

    @Test
    fun `cold boot resets crashed IN_FLIGHT entries to PENDING with isRetry true and loads dead letters`() {
        val crashed = SyncEntry(
            entryId = "e1",
            clientMutationId = "m1",
            entityId = "order-1",
            op = MutationOp.CREATE,
            payload = "{}",
            createdAt = 100L,
            state = EntryState.IN_FLIGHT,
            isRetry = false
        )
        val pending = SyncEntry(
            entryId = "e2",
            clientMutationId = "m2",
            entityId = "order-2",
            op = MutationOp.UPDATE,
            payload = """{"v":1}""",
            createdAt = 200L,
            state = EntryState.PENDING,
            isRetry = false
        )
        val dead = DeadLetterEntry(
            entry = pending.copy(entryId = "e-dead", lastError = "HTTP_400"),
            reason = "CLIENT_ERROR_400",
            failedAt = 50L
        )
        storage.savePending(listOf(crashed, pending))
        storage.saveDeadLetters(listOf(dead))

        val manager = createManager()

        val loadedPending = manager.getPendingEntries()
        assertEquals(2, loadedPending.size)
        assertEquals(EntryState.PENDING, loadedPending[0].state)
        assertTrue(loadedPending[0].isRetry)
        assertEquals(EntryState.PENDING, loadedPending[1].state)
        assertFalse(loadedPending[1].isRetry)
        assertEquals(listOf(dead), manager.getDeadLetterEntries())
    }

    @Test
    fun `enqueue validates entityId and normalizes payloads per operation`() {
        val manager = createManager()

        assertThrows(IllegalArgumentException::class.java) {
            manager.enqueue("   ", MutationOp.CREATE, "{}")
        }
        assertThrows(IllegalArgumentException::class.java) {
            manager.enqueue("e1", MutationOp.CREATE, null)
        }
        assertThrows(IllegalArgumentException::class.java) {
            manager.enqueue("e1", MutationOp.UPDATE, null)
        }

        assertEquals(EnqueueResult.ENQUEUED, manager.enqueue("e1", MutationOp.CREATE, "   "))
        assertEquals(EnqueueResult.ENQUEUED, manager.enqueue("e2", MutationOp.UPDATE, ""))
        assertEquals(EnqueueResult.ENQUEUED, manager.enqueue("e3", MutationOp.DELETE, null))
        assertEquals(EnqueueResult.ENQUEUED, manager.enqueue("e4", MutationOp.DELETE, "  "))

        val pending = manager.getPendingEntries()
        assertEquals("{}", pending[0].payload)
        assertEquals("{}", pending[1].payload)
        assertNull(pending[2].payload)
        assertEquals("  ", pending[3].payload)
    }

    @Test
    fun `enqueue coalesces pending UPDATE in-place, preserving position and createdAt while rotating clientMutationId`() {
        val manager = createManager()

        manager.enqueue("entity-a", MutationOp.UPDATE, """{"v":1}""", priority = 2)
        now = 20_000L
        manager.enqueue("entity-b", MutationOp.CREATE, """{"v":1}""")

        // Simulate a failed retry attempt on entity-a so we verify retry metadata resets on coalesce
        transport.enqueueResponse(HttpSyncResponse(statusCode = 503))
        transport.enqueueResponse(HttpSyncResponse(statusCode = 200))
        manager.syncNow()

        val beforeCoalesce = manager.getPendingEntries().single { it.entityId == "entity-a" }
        assertEquals(1, beforeCoalesce.attempts)
        assertTrue(beforeCoalesce.isRetry)
        assertTrue(beforeCoalesce.nextAttemptAt > 0L)

        // Add another entry so we can verify position preservation
        now = 30_000L
        manager.enqueue("entity-c", MutationOp.CREATE, """{"v":2}""")

        now = 40_000L
        val result = manager.enqueue("entity-a", MutationOp.UPDATE, """{"v":2}""", priority = 0)
        assertEquals(EnqueueResult.COALESCED, result)

        val entries = manager.getPendingEntries()
        assertEquals(2, entries.size)
        assertEquals("entity-a", entries[0].entityId)
        assertEquals("entity-c", entries[1].entityId)

        val coalesced = entries[0]
        assertEquals(beforeCoalesce.entryId, coalesced.entryId)
        assertEquals(beforeCoalesce.createdAt, coalesced.createdAt)
        assertEquals(beforeCoalesce.priority, coalesced.priority)
        assertNotEquals(beforeCoalesce.clientMutationId, coalesced.clientMutationId)
        assertEquals("""{"v":2}""", coalesced.payload)
        assertEquals(0, coalesced.attempts)
        assertFalse(coalesced.isRetry)
        assertEquals(0L, coalesced.nextAttemptAt)
    }

    @Test
    fun `enqueue does not coalesce CREATE, DELETE, or IN_FLIGHT UPDATE`() {
        val manager = createManager()

        assertEquals(EnqueueResult.ENQUEUED, manager.enqueue("e1", MutationOp.CREATE, """{"v":1}"""))
        assertEquals(EnqueueResult.ENQUEUED, manager.enqueue("e1", MutationOp.CREATE, """{"v":2}"""))
        assertEquals(EnqueueResult.ENQUEUED, manager.enqueue("e1", MutationOp.DELETE, null))
        assertEquals(3, manager.getPendingEntries().size)

        // Enqueue an UPDATE while another UPDATE for same entity is IN_FLIGHT
        val inFlightStorage = InMemoryLegacyStorage()
        lateinit var mgr: LegacySyncManager
        var nestedResult: EnqueueResult? = null
        val interceptTransport = object : SyncTransport {
            override fun send(request: HttpSyncRequest): HttpSyncResponse {
                if (request.entityId == "e-inflight" && nestedResult == null) {
                    nestedResult = mgr.enqueue("e-inflight", MutationOp.UPDATE, """{"v":2}""")
                }
                return HttpSyncResponse(statusCode = 200)
            }
        }
        mgr = createManager(storage = inFlightStorage, transport = interceptTransport)
        mgr.enqueue("e-inflight", MutationOp.UPDATE, """{"v":1}""")
        mgr.syncNow()

        assertEquals(EnqueueResult.ENQUEUED, nestedResult)
        assertEquals(1, mgr.getPendingEntries().size)
        assertEquals("""{"v":2}""", mgr.getPendingEntries().single().payload)
    }

    @Test
    fun `queue capacity evicts oldest low-priority pending item and never evicts high-priority items`() {
        val manager = createManager()

        // Fill with 50 items: index 0 is high-priority, index 1 is normal priority, rest high-priority
        manager.enqueue("high-0", MutationOp.CREATE, "{}", priority = 5)
        manager.enqueue("low-1", MutationOp.CREATE, "{}", priority = 0)
        for (i in 2 until 50) {
            manager.enqueue("high-$i", MutationOp.CREATE, "{}", priority = 1)
        }
        assertEquals(50, manager.getPendingEntries().size)

        // 51st item should evict low-1 (oldest priority <= 0)
        assertEquals(EnqueueResult.ENQUEUED, manager.enqueue("new-high", MutationOp.CREATE, "{}", priority = 1))
        val pendingIds = manager.getPendingEntries().map { it.entityId }
        assertEquals(50, pendingIds.size)
        assertFalse("low-1" in pendingIds)
        assertTrue("high-0" in pendingIds)
        assertTrue("new-high" in pendingIds)

        // Now all 50 items have priority > 0, so another enqueue must be rejected
        assertEquals(EnqueueResult.REJECTED_FULL, manager.enqueue("overflow", MutationOp.CREATE, "{}", priority = 10))
        assertEquals(50, manager.getPendingEntries().size)
    }

    @Test
    fun `coalescing succeeds even when queue is full of high-priority items`() {
        val manager = createManager()

        for (i in 0 until 50) {
            manager.enqueue("item-$i", MutationOp.UPDATE, """{"v":1}""", priority = 1)
        }
        assertEquals(EnqueueResult.COALESCED, manager.enqueue("item-10", MutationOp.UPDATE, """{"v":2}"""))
        assertEquals(50, manager.getPendingEntries().size)
        assertEquals("""{"v":2}""", manager.getPendingEntries().single { it.entityId == "item-10" }.payload)
    }

    @Test
    fun `syncNow processes higher priority items first and preserves FIFO within equal priority`() {
        val manager = createManager()

        manager.enqueue("p0-first", MutationOp.CREATE, "{}", priority = 0)
        manager.enqueue("p2-first", MutationOp.CREATE, "{}", priority = 2)
        manager.enqueue("p0-second", MutationOp.CREATE, "{}", priority = 0)
        manager.enqueue("p2-second", MutationOp.CREATE, "{}", priority = 2)
        manager.enqueue("p1-only", MutationOp.CREATE, "{}", priority = 1)

        repeat(5) { transport.enqueueResponse(HttpSyncResponse(statusCode = 200)) }

        val summary = manager.syncNow()

        assertEquals(5, summary.processed)
        assertEquals(5, summary.synced)
        assertEquals(0, summary.deduplicated)
        assertFalse(summary.abortedEarly)
        assertEquals(
            listOf("p2-first", "p2-second", "p1-only", "p0-first", "p0-second"),
            transport.sentRequests.map { it.entityId }
        )
        assertTrue(manager.getPendingEntries().isEmpty())
    }

    @Test
    fun `syncNow handles 409 ALREADY_APPLIED as deduplicated success and other 409 as permanent client error`() {
        val manager = createManager()
        val syncedEvents = mutableListOf<Pair<String, Boolean>>()
        val deadLetterEvents = mutableListOf<DeadLetterEntry>()

        manager.addListener(object : SyncListener {
            override fun onItemSynced(entry: SyncEntry, deduplicated: Boolean) {
                syncedEvents.add(entry.entityId to deduplicated)
            }

            override fun onItemDeadLettered(deadLetter: DeadLetterEntry) {
                deadLetterEvents.add(deadLetter)
            }
        })

        manager.enqueue("dup-entity", MutationOp.CREATE, "{}")
        manager.enqueue("conflict-entity", MutationOp.UPDATE, "{}")

        transport.enqueueResponse(HttpSyncResponse(statusCode = 409, body = "Mutation ALREADY_APPLIED on server"))
        transport.enqueueResponse(HttpSyncResponse(statusCode = 409, body = "STALE_VERSION"))

        val summary = manager.syncNow()

        assertEquals(2, summary.processed)
        assertEquals(1, summary.synced)
        assertEquals(1, summary.deduplicated)
        assertEquals(1, summary.deadLettered)
        assertFalse(summary.abortedEarly)

        assertEquals(listOf("dup-entity" to true), syncedEvents)
        assertEquals(1, deadLetterEvents.size)
        assertEquals("CLIENT_ERROR_409", deadLetterEvents[0].reason)
        assertEquals("HTTP_409", deadLetterEvents[0].entry.lastError)
        assertEquals(0, manager.consecutiveServerFailures)
        assertEquals(409, manager.lastErrorCode)
    }

    @Test
    fun `401 pauses sync immediately without consuming attempt and onAuthRefreshed resets backoff and resumes`() {
        val manager = createManager()
        val pausedEntries = mutableListOf<SyncEntry>()

        manager.addListener(object : SyncListener {
            override fun onAuthPaused(entry: SyncEntry) {
                pausedEntries.add(entry)
            }
        })

        manager.enqueue("e1", MutationOp.CREATE, "{}")
        manager.enqueue("e2", MutationOp.CREATE, "{}")

        // First fail e1 with 429 so e1 gets future nextAttemptAt, then fail e2 with 401
        transport.enqueueResponse(HttpSyncResponse(statusCode = 429, retryAfterSeconds = 60))
        transport.enqueueResponse(HttpSyncResponse(statusCode = 401))

        val firstSummary = manager.syncNow()

        assertEquals(2, firstSummary.processed)
        assertEquals(1, firstSummary.retried)
        assertTrue(firstSummary.abortedEarly)
        assertEquals("AUTH_401", firstSummary.abortReason)
        assertTrue(manager.isPausedForAuth)
        assertEquals(401, manager.lastErrorCode)
        assertEquals(listOf("e2"), pausedEntries.map { it.entityId })

        val e2 = manager.getPendingEntries().single { it.entityId == "e2" }
        assertEquals(EntryState.PENDING, e2.state)
        assertEquals(0, e2.attempts)
        assertFalse(e2.isRetry)

        // Calling syncNow while paused aborts immediately without sending anything
        val pausedSummary = manager.syncNow()
        assertEquals(0, pausedSummary.processed)
        assertTrue(pausedSummary.abortedEarly)
        assertEquals("AUTH_PAUSED", pausedSummary.abortReason)
        assertEquals(2, transport.sentRequests.size)

        // onAuthRefreshed unpauses and resets nextAttemptAt for all pending items (including e1's 60s backoff)
        manager.onAuthRefreshed()
        assertFalse(manager.isPausedForAuth)
        assertTrue(manager.getPendingEntries().all { it.nextAttemptAt == 0L })

        transport.enqueueResponse(HttpSyncResponse(statusCode = 200))
        transport.enqueueResponse(HttpSyncResponse(statusCode = 200))
        val resumedSummary = manager.syncNow()

        assertEquals(2, resumedSummary.processed)
        assertEquals(2, resumedSummary.synced)
        assertFalse(resumedSummary.abortedEarly)
        assertTrue(manager.getPendingEntries().isEmpty())
    }

    @Test
    fun `429 rate limit honors uncapped Retry-After or defaults to 5s without affecting retry cap or failure streak`() {
        val manager = createManager()
        val retryDelays = mutableListOf<Pair<Long, Int?>>()

        manager.addListener(object : SyncListener {
            override fun onItemRetryScheduled(entry: SyncEntry, delayMs: Long, statusCode: Int?) {
                retryDelays.add(delayMs to statusCode)
            }
        })

        manager.enqueue("e1", MutationOp.CREATE, "{}")
        manager.enqueue("e2", MutationOp.CREATE, "{}")
        manager.enqueue("e3", MutationOp.CREATE, "{}")

        transport.enqueueResponse(HttpSyncResponse(statusCode = 429, retryAfterSeconds = 120))
        transport.enqueueResponse(HttpSyncResponse(statusCode = 429, retryAfterSeconds = null))
        transport.enqueueResponse(HttpSyncResponse(statusCode = 429, retryAfterSeconds = 0))

        val summary = manager.syncNow()

        assertEquals(3, summary.processed)
        assertEquals(3, summary.retried)
        assertFalse(summary.abortedEarly)
        assertEquals(0, manager.consecutiveServerFailures)
        assertEquals(429, manager.lastErrorCode)
        assertEquals(listOf(120_000L to 429, 5_000L to 429, 5_000L to 429), retryDelays)

        val entries = manager.getPendingEntries()
        assertEquals(now + 120_000L, entries[0].nextAttemptAt)
        assertEquals(now + 5_000L, entries[1].nextAttemptAt)
        assertEquals(now + 5_000L, entries[2].nextAttemptAt)
        assertTrue(entries.all { it.attempts == 0 && it.isRetry && it.lastError == "HTTP_429" })
    }

    @Test
    fun `transient failures follow exponential backoff and dead-letter on 4th attempt`() {
        val manager = createManager()
        val scheduledDelays = mutableListOf<Long>()
        val deadLetters = mutableListOf<DeadLetterEntry>()

        manager.addListener(object : SyncListener {
            override fun onItemRetryScheduled(entry: SyncEntry, delayMs: Long, statusCode: Int?) {
                scheduledDelays.add(delayMs)
            }

            override fun onItemDeadLettered(deadLetter: DeadLetterEntry) {
                deadLetters.add(deadLetter)
            }
        })

        manager.enqueue("e1", MutationOp.CREATE, "{}")

        // Attempt 1 -> 1s backoff
        transport.enqueueResponse(HttpSyncResponse(statusCode = 500))
        var summary = manager.syncNow()
        assertEquals(1, summary.retried)
        assertEquals(500, manager.lastErrorCode)
        assertEquals(1, manager.getPendingEntries().single().attempts)

        // Not ready yet before backoff expires
        now += 999L
        assertEquals(0, manager.syncNow().processed)

        // Attempt 2 -> 2s backoff (also hits circuit breaker threshold of 2 consecutive failures)
        now += 1L
        transport.enqueueResponse(HttpSyncResponse(statusCode = 502))
        summary = manager.syncNow()
        assertEquals(1, summary.retried)
        assertTrue(summary.abortedEarly)
        assertEquals("CIRCUIT_BREAKER", summary.abortReason)

        // Attempt 3 -> 4s backoff
        now += 2_000L
        transport.enqueueResponse(HttpSyncResponse(statusCode = 503))
        summary = manager.syncNow()
        assertEquals(1, summary.retried)

        // Attempt 4 -> exceeds maxRetries (3) -> dead-lettered
        now += 4_000L
        transport.enqueueResponse(HttpSyncResponse(statusCode = 504))
        summary = manager.syncNow()
        assertEquals(1, summary.deadLettered)
        assertEquals(0, summary.retried)
        assertTrue(manager.getPendingEntries().isEmpty())

        assertEquals(listOf(1_000L, 2_000L, 4_000L), scheduledDelays)
        assertEquals(1, deadLetters.size)
        assertEquals("MAX_RETRIES_HTTP_504", deadLetters.single().reason)
        assertEquals("MAX_RETRIES_HTTP_504", deadLetters.single().entry.lastError)
        assertEquals(4, deadLetters.single().entry.attempts)
    }

    @Test
    fun `transport exceptions are treated as timeouts and trigger circuit breaker on 2nd consecutive failure`() {
        val manager = createManager()

        manager.enqueue("e1", MutationOp.CREATE, "{}")
        manager.enqueue("e2", MutationOp.CREATE, "{}")
        manager.enqueue("e3", MutationOp.CREATE, "{}")

        transport.enqueueAction { throw RuntimeException("Connection reset") }
        transport.enqueueAction { HttpSyncResponse(statusCode = 503) }
        transport.enqueueAction { HttpSyncResponse(statusCode = 200) }

        val summary = manager.syncNow()

        assertEquals(2, summary.processed)
        assertEquals(2, summary.retried)
        assertTrue(summary.abortedEarly)
        assertEquals("CIRCUIT_BREAKER", summary.abortReason)
        assertEquals(2, manager.consecutiveServerFailures)
        assertEquals(503, manager.lastErrorCode)

        val entries = manager.getPendingEntries()
        assertEquals("TIMEOUT", entries[0].lastError)
        assertEquals("HTTP_503", entries[1].lastError)
        assertEquals(0, entries[2].attempts) // e3 was never attempted due to circuit breaker
    }

    @Test
    fun `timeout dead-letter uses MAX_RETRIES_TIMEOUT and null lastErrorCode`() {
        val manager = createManager()
        manager.enqueue("e1", MutationOp.CREATE, "{}")

        repeat(4) {
            transport.enqueueAction { throw RuntimeException("timeout") }
            manager.syncNow()
            now += 10_000L
        }

        assertNull(manager.lastErrorCode)
        val dl = manager.getDeadLetterEntries().single()
        assertEquals("MAX_RETRIES_TIMEOUT", dl.reason)
        assertEquals("MAX_RETRIES_TIMEOUT", dl.entry.lastError)
    }

    @Test
    fun `permanent 4xx errors dead-letter item without incrementing server failure streak or aborting batch`() {
        val manager = createManager()

        manager.enqueue("bad-req", MutationOp.CREATE, "{}")
        manager.enqueue("ok-req", MutationOp.CREATE, "{}")

        transport.enqueueResponse(HttpSyncResponse(statusCode = 400))
        transport.enqueueResponse(HttpSyncResponse(statusCode = 201))

        val summary = manager.syncNow()

        assertEquals(2, summary.processed)
        assertEquals(1, summary.deadLettered)
        assertEquals(1, summary.synced)
        assertFalse(summary.abortedEarly)
        assertEquals(0, manager.consecutiveServerFailures)
        assertNull(manager.lastErrorCode) // cleared by subsequent 201

        val dl = manager.getDeadLetterEntries().single()
        assertEquals("CLIENT_ERROR_400", dl.reason)
        assertEquals("HTTP_400", dl.entry.lastError)
        assertEquals(now, dl.failedAt)
    }

    @Test
    fun `cancel removes pending entry immediately and silently drops in-flight entry without callbacks`() {
        val manager = createManager()
        var callbackCount = 0
        manager.addListener(object : SyncListener {
            override fun onItemSynced(entry: SyncEntry, deduplicated: Boolean) { callbackCount++ }
            override fun onItemRetryScheduled(entry: SyncEntry, delayMs: Long, statusCode: Int?) { callbackCount++ }
            override fun onItemDeadLettered(deadLetter: DeadLetterEntry) { callbackCount++ }
            override fun onAuthPaused(entry: SyncEntry) { callbackCount++ }
        })

        assertFalse(manager.cancel("non-existent"))

        manager.enqueue("pending-cancel", MutationOp.CREATE, "{}")
        val pendingId = manager.getPendingEntries().single().entryId
        assertTrue(manager.cancel(pendingId))
        assertTrue(manager.getPendingEntries().isEmpty())
        assertTrue(storage.loadPending().isEmpty())

        // In-flight cancellation
        manager.enqueue("inflight-cancel", MutationOp.CREATE, "{}")
        val inFlightId = manager.getPendingEntries().single().entryId
        transport.enqueueAction {
            assertTrue(manager.cancel(inFlightId))
            HttpSyncResponse(statusCode = 500)
        }

        val summary = manager.syncNow()
        assertEquals(1, summary.processed)
        assertEquals(0, summary.synced)
        assertEquals(0, summary.retried)
        assertEquals(0, summary.deadLettered)
        assertEquals(0, callbackCount)
        assertEquals(0, manager.consecutiveServerFailures)
        assertNull(manager.lastErrorCode)
        assertTrue(manager.getPendingEntries().isEmpty())
        assertTrue(storage.loadPending().isEmpty())
    }

    @Test
    fun `storage is persisted before listener callbacks are invoked`() {
        val manager = createManager()
        var pendingCountDuringSynced = -1
        var deadLetterCountDuringDeadLetter = -1
        var pendingStateDuringRetry: EntryState? = null
        var pausedDuringAuthCallback = false

        manager.addListener(object : SyncListener {
            override fun onItemSynced(entry: SyncEntry, deduplicated: Boolean) {
                pendingCountDuringSynced = storage.loadPending().size
            }

            override fun onItemDeadLettered(deadLetter: DeadLetterEntry) {
                deadLetterCountDuringDeadLetter = storage.loadDeadLetters().size
            }

            override fun onItemRetryScheduled(entry: SyncEntry, delayMs: Long, statusCode: Int?) {
                pendingStateDuringRetry = storage.loadPending().single { it.entryId == entry.entryId }.state
            }

            override fun onAuthPaused(entry: SyncEntry) {
                pausedDuringAuthCallback = manager.isPausedForAuth &&
                    storage.loadPending().single { it.entryId == entry.entryId }.state == EntryState.PENDING
            }
        })

        manager.enqueue("e1", MutationOp.CREATE, "{}")
        manager.enqueue("e2", MutationOp.CREATE, "{}")
        manager.enqueue("e3", MutationOp.CREATE, "{}")
        manager.enqueue("e4", MutationOp.CREATE, "{}")

        transport.enqueueResponse(HttpSyncResponse(statusCode = 200))
        transport.enqueueResponse(HttpSyncResponse(statusCode = 400))
        transport.enqueueResponse(HttpSyncResponse(statusCode = 429, retryAfterSeconds = 10))
        transport.enqueueResponse(HttpSyncResponse(statusCode = 401))

        manager.syncNow()

        assertEquals(3, pendingCountDuringSynced)
        assertEquals(1, deadLetterCountDuringDeadLetter)
        assertEquals(EntryState.PENDING, pendingStateDuringRetry)
        assertTrue(pausedDuringAuthCallback)
    }

    @Test
    fun `listener exceptions are swallowed and listener list modifications during callback are safe`() {
        val manager = createManager()
        val observed = mutableListOf<String>()

        lateinit var selfRemovingListener: SyncListener
        selfRemovingListener = object : SyncListener {
            override fun onItemSynced(entry: SyncEntry, deduplicated: Boolean) {
                observed.add("self-removing:${entry.entityId}")
                manager.removeListener(selfRemovingListener)
            }
        }
        val throwingListener = object : SyncListener {
            override fun onItemSynced(entry: SyncEntry, deduplicated: Boolean) {
                throw IllegalStateException("UI crashed")
            }
        }
        val healthyListener = object : SyncListener {
            override fun onItemSynced(entry: SyncEntry, deduplicated: Boolean) {
                observed.add("healthy:${entry.entityId}")
            }
        }

        // Duplicate add should be ignored
        manager.addListener(selfRemovingListener)
        manager.addListener(throwingListener)
        manager.addListener(healthyListener)
        manager.addListener(healthyListener)

        manager.enqueue("e1", MutationOp.CREATE, "{}")
        manager.enqueue("e2", MutationOp.CREATE, "{}")
        transport.enqueueResponse(HttpSyncResponse(statusCode = 200))
        transport.enqueueResponse(HttpSyncResponse(statusCode = 200))

        val summary = manager.syncNow()

        assertEquals(2, summary.synced)
        assertEquals(listOf("self-removing:e1", "healthy:e1", "healthy:e2"), observed)
    }

    @Test
    fun `listener cancelling a queued item mid-batch skips that item`() {
        val manager = createManager()
        manager.enqueue("e1", MutationOp.CREATE, "{}")
        manager.enqueue("e2", MutationOp.CREATE, "{}")
        val e2Id = manager.getPendingEntries()[1].entryId

        manager.addListener(object : SyncListener {
            override fun onItemSynced(entry: SyncEntry, deduplicated: Boolean) {
                if (entry.entityId == "e1") {
                    manager.cancel(e2Id)
                }
            }
        })

        transport.enqueueResponse(HttpSyncResponse(statusCode = 200))
        transport.enqueueResponse(HttpSyncResponse(statusCode = 200))

        val summary = manager.syncNow()
        assertEquals(1, summary.processed)
        assertEquals(1, summary.synced)
        assertTrue(manager.getPendingEntries().isEmpty())
    }

    @Test
    fun `snapshot getters return defensive copies`() {
        val manager = createManager()
        manager.enqueue("e1", MutationOp.CREATE, """{"v":1}""")
        manager.enqueue("e2", MutationOp.CREATE, """{"v":1}""")
        transport.enqueueResponse(HttpSyncResponse(statusCode = 400))
        transport.enqueueResponse(HttpSyncResponse(statusCode = 429, retryAfterSeconds = 30))
        manager.syncNow()

        val pendingCopy = manager.getPendingEntries()
        pendingCopy.single().payload = "MUTATED"
        assertEquals("""{"v":1}""", manager.getPendingEntries().single().payload)

        val deadCopy = manager.getDeadLetterEntries()
        deadCopy.single().entry.payload = "MUTATED"
        assertEquals("""{"v":1}""", manager.getDeadLetterEntries().single().entry.payload)
    }

    @Test
    fun `no-arg constructor delegates dynamically to SyncServiceLocator for backward compatibility`() {
        var fakeTime = 5_000L
        var idSeq = 100
        SyncServiceLocator.clock = { fakeTime }
        SyncServiceLocator.idGenerator = { "legacy-${idSeq++}" }
        SyncServiceLocator.storage = InMemoryLegacyStorage()

        val manager = LegacySyncManager()

        // Swap transport and advance clock AFTER construction to verify dynamic delegation
        val locatorTransport = ScriptedTransport()
        locatorTransport.enqueueResponse(HttpSyncResponse(statusCode = 200))
        SyncServiceLocator.transport = locatorTransport
        fakeTime = 9_000L

        assertEquals(EnqueueResult.ENQUEUED, manager.enqueue("legacy-e1", MutationOp.CREATE, "{}"))
        val entry = manager.getPendingEntries().single()
        assertEquals("legacy-100", entry.entryId)
        assertEquals("legacy-101", entry.clientMutationId)
        assertEquals(9_000L, entry.createdAt)

        val summary = manager.syncNow()
        assertEquals(1, summary.synced)
        assertTrue(manager.getPendingEntries().isEmpty())
    }

    private class ScriptedTransport : SyncTransport {
        private val actions = ArrayDeque<(HttpSyncRequest) -> HttpSyncResponse>()
        val sentRequests = mutableListOf<HttpSyncRequest>()

        fun enqueueResponse(response: HttpSyncResponse) {
            actions.addLast { response }
        }

        fun enqueueAction(action: (HttpSyncRequest) -> HttpSyncResponse) {
            actions.addLast(action)
        }

        override fun send(request: HttpSyncRequest): HttpSyncResponse {
            sentRequests.add(request)
            val action = actions.removeFirstOrNull()
                ?: error("No scripted response configured for request: $request")
            return action(request)
        }
    }
}
