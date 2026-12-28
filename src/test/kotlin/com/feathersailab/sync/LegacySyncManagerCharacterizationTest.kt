package com.feathersailab.sync

import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Nested
import org.junit.jupiter.api.Test

/**
 * Characterization tests locking down every observable behavior, edge case,
 * ordering guarantee, and quirk of [LegacySyncManager] as it exists today.
 *
 * These tests intentionally document and assert CURRENT legacy behavior
 * (including quirks such as off-by-one retries, whitespace payload coercion,
 * uncapped Retry-After, and persistent circuit-breaker failure streaks).
 */
class LegacySyncManagerCharacterizationTest {

    private class FakeClock(var now: Long = 1_000L) {
        fun tick(deltaMs: Long) {
            now += deltaMs
        }

        operator fun invoke(): Long = now
    }

    private class SequentialIdGenerator(private val prefix: String = "id") {
        private var counter = 0
        operator fun invoke(): String = "$prefix-${++counter}"
    }

    private class RecordingStorage(
        initialPending: List<SyncEntry> = emptyList(),
        initialDeadLetters: List<DeadLetterEntry> = emptyList()
    ) : SyncStorage {
        private var pending: List<SyncEntry> = initialPending.map { it.copy() }
        private var deadLetters: List<DeadLetterEntry> = initialDeadLetters.map { it.copy(entry = it.entry.copy()) }

        var loadPendingCalls = 0
        var loadDeadLettersCalls = 0
        val savedPendingSnapshots = mutableListOf<List<SyncEntry>>()
        val savedDeadLetterSnapshots = mutableListOf<List<DeadLetterEntry>>()

        override fun loadPending(): List<SyncEntry> {
            loadPendingCalls++
            return pending.map { it.copy() }
        }

        override fun savePending(entries: List<SyncEntry>) {
            val snapshot = entries.map { it.copy() }
            pending = snapshot
            savedPendingSnapshots.add(snapshot)
        }

        override fun loadDeadLetters(): List<DeadLetterEntry> {
            loadDeadLettersCalls++
            return deadLetters.map { it.copy(entry = it.entry.copy()) }
        }

        override fun saveDeadLetters(entries: List<DeadLetterEntry>) {
            val snapshot = entries.map { it.copy(entry = it.entry.copy()) }
            deadLetters = snapshot
            savedDeadLetterSnapshots.add(snapshot)
        }

        fun currentPending(): List<SyncEntry> = pending.map { it.copy() }
        fun currentDeadLetters(): List<DeadLetterEntry> = deadLetters.map { it.copy(entry = it.entry.copy()) }
    }

    private class ScriptedTransport(
        private val handler: (HttpSyncRequest) -> HttpSyncResponse = { HttpSyncResponse(200, "OK") }
    ) : SyncTransport {
        val requests = mutableListOf<HttpSyncRequest>()

        override fun send(request: HttpSyncRequest): HttpSyncResponse {
            requests.add(request)
            return handler(request)
        }
    }

    private class RecordingListener : SyncListener {
        val synced = mutableListOf<Pair<SyncEntry, Boolean>>()
        val retried = mutableListOf<Triple<SyncEntry, Long, Int?>>()
        val deadLettered = mutableListOf<DeadLetterEntry>()
        val authPaused = mutableListOf<SyncEntry>()

        override fun onItemSynced(entry: SyncEntry, deduplicated: Boolean) {
            synced.add(entry to deduplicated)
        }

        override fun onItemRetryScheduled(entry: SyncEntry, delayMs: Long, statusCode: Int?) {
            retried.add(Triple(entry, delayMs, statusCode))
        }

        override fun onItemDeadLettered(deadLetter: DeadLetterEntry) {
            deadLettered.add(deadLetter)
        }

        override fun onAuthPaused(entry: SyncEntry) {
            authPaused.add(entry)
        }
    }

    private fun createManager(
        clock: FakeClock = FakeClock(),
        ids: SequentialIdGenerator = SequentialIdGenerator(),
        storage: RecordingStorage = RecordingStorage(),
        transport: SyncTransport = ScriptedTransport()
    ): LegacySyncManager = LegacySyncManager(
        clockProvider = { clock() },
        idGeneratorProvider = { ids() },
        storageProvider = { storage },
        transportProvider = { transport }
    )

    @AfterEach
    fun tearDownServiceLocator() {
        SyncServiceLocator.resetDefaults()
    }

    @Nested
    @DisplayName("Cold Boot, Persistence, Defensive Copies, and Default Wiring")
    inner class ColdBootAndPersistence {

        @Test
        fun `init loads pending and dead letters and resets crashed IN_FLIGHT entries to PENDING with isRetry true`() {
            val crashedInFlight = SyncEntry(
                entryId = "e-1",
                clientMutationId = "m-1",
                entityId = "order-1",
                op = MutationOp.CREATE,
                payload = """{"a":1}""",
                priority = 5,
                createdAt = 100L,
                state = EntryState.IN_FLIGHT,
                attempts = 2,
                nextAttemptAt = 500L,
                isRetry = false,
                lastError = "TIMEOUT"
            )
            val normalPending = SyncEntry(
                entryId = "e-2",
                clientMutationId = "m-2",
                entityId = "order-2",
                op = MutationOp.UPDATE,
                payload = """{"a":2}""",
                priority = 0,
                createdAt = 200L,
                state = EntryState.PENDING,
                attempts = 1,
                nextAttemptAt = 300L,
                isRetry = false
            )
            val existingDeadLetter = DeadLetterEntry(
                entry = SyncEntry(
                    entryId = "e-dead",
                    clientMutationId = "m-dead",
                    entityId = "order-dead",
                    op = MutationOp.DELETE,
                    payload = null,
                    createdAt = 50L
                ),
                reason = "CLIENT_ERROR_400",
                failedAt = 75L
            )

            val storage = RecordingStorage(
                initialPending = listOf(crashedInFlight, normalPending),
                initialDeadLetters = listOf(existingDeadLetter)
            )
            val manager = createManager(storage = storage)

            assertEquals(1, storage.loadPendingCalls)
            assertEquals(1, storage.loadDeadLettersCalls)
            // Quirk: init does not persist recovered IN_FLIGHT -> PENDING changes until a later mutation/sync
            assertTrue(storage.savedPendingSnapshots.isEmpty())

            assertFalse(manager.isPausedForAuth)
            assertEquals(0, manager.consecutiveServerFailures)
            assertNull(manager.lastErrorCode)

            val pending = manager.getPendingEntries()
            assertEquals(2, pending.size)
            assertEquals(EntryState.PENDING, pending[0].state)
            assertTrue(pending[0].isRetry)
            assertEquals(2, pending[0].attempts)
            assertEquals(500L, pending[0].nextAttemptAt)
            assertEquals("m-1", pending[0].clientMutationId)

            assertEquals(EntryState.PENDING, pending[1].state)
            assertFalse(pending[1].isRetry)

            val dead = manager.getDeadLetterEntries()
            assertEquals(1, dead.size)
            assertEquals("e-dead", dead[0].entry.entryId)
            assertEquals("CLIENT_ERROR_400", dead[0].reason)
            assertEquals(75L, dead[0].failedAt)
        }

        @Test
        fun `getPendingEntries and getDeadLetterEntries return defensive copies`() {
            val dead = DeadLetterEntry(
                entry = SyncEntry(
                    entryId = "d-1",
                    clientMutationId = "dm-1",
                    entityId = "ent-d",
                    op = MutationOp.CREATE,
                    payload = "orig-dead",
                    createdAt = 10L
                ),
                reason = "CLIENT_ERROR_422",
                failedAt = 20L
            )
            val storage = RecordingStorage(initialDeadLetters = listOf(dead))
            val manager = createManager(storage = storage)
            manager.enqueue("ent-1", MutationOp.CREATE, "orig-pending")

            val pendingCopy = manager.getPendingEntries()
            pendingCopy[0].payload = "MUTATED"
            pendingCopy[0].state = EntryState.IN_FLIGHT

            val deadCopy = manager.getDeadLetterEntries()
            deadCopy[0].entry.payload = "MUTATED-DEAD"

            assertEquals("orig-pending", manager.getPendingEntries()[0].payload)
            assertEquals(EntryState.PENDING, manager.getPendingEntries()[0].state)
            assertEquals("orig-dead", manager.getDeadLetterEntries()[0].entry.payload)
        }

        @Test
        fun `default no-arg constructor delegates to SyncServiceLocator providers`() {
            val clock = FakeClock(42_000L)
            val ids = SequentialIdGenerator("loc")
            val storage = RecordingStorage()
            val transport = ScriptedTransport { HttpSyncResponse(200, "OK") }

            SyncServiceLocator.clock = { clock() }
            SyncServiceLocator.idGenerator = { ids() }
            SyncServiceLocator.storage = storage
            SyncServiceLocator.transport = transport

            val manager = LegacySyncManager()
            val result = manager.enqueue("entity-loc", MutationOp.CREATE, """{"ok":true}""")
            assertEquals(EnqueueResult.ENQUEUED, result)
            assertEquals(1, manager.getPendingEntries().size)
            assertEquals("loc-1", manager.getPendingEntries()[0].entryId)
            assertEquals("loc-2", manager.getPendingEntries()[0].clientMutationId)
            assertEquals(42_000L, manager.getPendingEntries()[0].createdAt)

            val summary = manager.syncNow()
            assertEquals(SyncBatchSummary(1, 1, 0, 0, 0, false, null), summary)
            assertEquals(1, transport.requests.size)
            assertTrue(manager.getPendingEntries().isEmpty())
        }
    }

    @Nested
    @DisplayName("Enqueue Validation and Payload Normalization")
    inner class EnqueueValidationAndNormalization {

        @Test
        fun `rejects empty and whitespace-only entityId`() {
            val manager = createManager()

            val exEmpty = assertThrows(IllegalArgumentException::class.java) {
                manager.enqueue("", MutationOp.CREATE, "{}")
            }
            assertEquals("entityId cannot be blank", exEmpty.message)

            val exBlank = assertThrows(IllegalArgumentException::class.java) {
                manager.enqueue("   \t\n ", MutationOp.DELETE, null)
            }
            assertEquals("entityId cannot be blank", exBlank.message)
        }

        @Test
        fun `rejects null payload for CREATE and UPDATE`() {
            val manager = createManager()

            val createEx = assertThrows(IllegalArgumentException::class.java) {
                manager.enqueue("e-1", MutationOp.CREATE, null)
            }
            assertEquals("payload required for CREATE", createEx.message)

            val updateEx = assertThrows(IllegalArgumentException::class.java) {
                manager.enqueue("e-1", MutationOp.UPDATE, null)
            }
            assertEquals("payload required for UPDATE", updateEx.message)
        }

        @Test
        fun `coerces blank payload to empty JSON object for CREATE and UPDATE while preserving non-blank verbatim`() {
            val manager = createManager()

            manager.enqueue("e-1", MutationOp.CREATE, "")
            manager.enqueue("e-2", MutationOp.CREATE, "   \t\n ")
            manager.enqueue("e-3", MutationOp.UPDATE, "   ")
            manager.enqueue("e-4", MutationOp.CREATE, "  raw-text  ")

            val entries = manager.getPendingEntries()
            assertEquals("{}", entries[0].payload)
            assertEquals("{}", entries[1].payload)
            assertEquals("{}", entries[2].payload)
            assertEquals("  raw-text  ", entries[3].payload)
        }

        @Test
        fun `allows null, empty, whitespace, and non-blank payloads verbatim for DELETE`() {
            val manager = createManager()

            manager.enqueue("e-1", MutationOp.DELETE, null)
            manager.enqueue("e-2", MutationOp.DELETE, "")
            manager.enqueue("e-3", MutationOp.DELETE, "   ")
            manager.enqueue("e-4", MutationOp.DELETE, """{"soft":true}""")

            val entries = manager.getPendingEntries()
            assertNull(entries[0].payload)
            assertEquals("", entries[1].payload)
            assertEquals("   ", entries[2].payload)
            assertEquals("""{"soft":true}""", entries[3].payload)
        }

        @Test
        fun `assigns entryId then clientMutationId, captures createdAt, defaults priority to 0, and persists`() {
            val clock = FakeClock(9_999L)
            val ids = SequentialIdGenerator("gen")
            val storage = RecordingStorage()
            val manager = createManager(clock = clock, ids = ids, storage = storage)

            val result = manager.enqueue("entity-1", MutationOp.CREATE, """{"v":1}""")
            assertEquals(EnqueueResult.ENQUEUED, result)

            val entry = manager.getPendingEntries().single()
            assertEquals("gen-1", entry.entryId)
            assertEquals("gen-2", entry.clientMutationId)
            assertEquals("entity-1", entry.entityId)
            assertEquals(MutationOp.CREATE, entry.op)
            assertEquals("""{"v":1}""", entry.payload)
            assertEquals(0, entry.priority)
            assertEquals(9_999L, entry.createdAt)
            assertEquals(EntryState.PENDING, entry.state)
            assertEquals(0, entry.attempts)
            assertEquals(0L, entry.nextAttemptAt)
            assertFalse(entry.isRetry)
            assertNull(entry.lastError)

            assertEquals(1, storage.savedPendingSnapshots.size)
            assertEquals(entry, storage.currentPending().single())
        }
    }

    @Nested
    @DisplayName("Coalescing and Queue Capacity (50 Max)")
    inner class CoalescingAndQueueCapacity {

        @Test
        fun `coalesces PENDING UPDATE for same entityId in-place, rotating clientMutationId and resetting retry state`() {
            val clock = FakeClock(1_000L)
            val ids = SequentialIdGenerator("id")
            val storage = RecordingStorage()
            val transport = ScriptedTransport { HttpSyncResponse(503, "Unavailable") }
            val manager = createManager(clock = clock, ids = ids, storage = storage, transport = transport)

            manager.enqueue("other", MutationOp.CREATE, """{"k":0}""", priority = 1)
            manager.enqueue("target", MutationOp.UPDATE, """{"v":1}""", priority = 2)
            manager.enqueue("tail", MutationOp.DELETE, null, priority = 0)

            // Trigger 1 failed attempt on target (high priority 2 runs first, then other fails -> circuit breaker)
            manager.syncNow()
            val beforeCoalesce = manager.getPendingEntries().first { it.entityId == "target" }
            assertEquals(1, beforeCoalesce.attempts)
            assertTrue(beforeCoalesce.isRetry)
            assertEquals(2_000L, beforeCoalesce.nextAttemptAt)
            assertEquals("HTTP_503", beforeCoalesce.lastError)
            val originalEntryId = beforeCoalesce.entryId
            val originalMutationId = beforeCoalesce.clientMutationId

            clock.tick(50_000L)
            // Enqueue another UPDATE for target with whitespace payload and different priority
            val result = manager.enqueue("target", MutationOp.UPDATE, "   ", priority = 99)
            assertEquals(EnqueueResult.COALESCED, result)

            val entries = manager.getPendingEntries()
            assertEquals(3, entries.size)
            // Position preserved (index 1)
            val coalesced = entries[1]
            assertEquals("target", coalesced.entityId)
            assertEquals(originalEntryId, coalesced.entryId)
            assertNotEquals(originalMutationId, coalesced.clientMutationId)
            assertEquals("{}", coalesced.payload)
            assertEquals(1_000L, coalesced.createdAt)
            // Quirks: priority and lastError are preserved on coalescing
            assertEquals(2, coalesced.priority)
            assertEquals("HTTP_503", coalesced.lastError)
            // Retry metadata reset
            assertEquals(0, coalesced.attempts)
            assertFalse(coalesced.isRetry)
            assertEquals(0L, coalesced.nextAttemptAt)
            assertEquals(coalesced, storage.currentPending()[1])
        }

        @Test
        fun `does not coalesce CREATE, DELETE, mismatched op, different entityId, or IN_FLIGHT UPDATE`() {
            val clock = FakeClock(1_000L)
            lateinit var manager: LegacySyncManager
            var inFlightEnqueueResult: EnqueueResult? = null

            val transport = ScriptedTransport { req ->
                if (req.entityId == "inflight-ent" && inFlightEnqueueResult == null) {
                    inFlightEnqueueResult = manager.enqueue("inflight-ent", MutationOp.UPDATE, """{"v":2}""")
                }
                HttpSyncResponse(200, "OK")
            }
            manager = createManager(clock = clock, transport = transport)

            // Same entityId with CREATE -> UPDATE does not coalesce
            assertEquals(EnqueueResult.ENQUEUED, manager.enqueue("e-create", MutationOp.CREATE, """{"v":1}"""))
            assertEquals(EnqueueResult.ENQUEUED, manager.enqueue("e-create", MutationOp.UPDATE, """{"v":2}"""))
            // Duplicate CREATE or DELETE does not coalesce
            assertEquals(EnqueueResult.ENQUEUED, manager.enqueue("e-create", MutationOp.CREATE, """{"v":3}"""))
            assertEquals(EnqueueResult.ENQUEUED, manager.enqueue("e-del", MutationOp.DELETE, null))
            assertEquals(EnqueueResult.ENQUEUED, manager.enqueue("e-del", MutationOp.DELETE, null))
            assertEquals(5, manager.getPendingEntries().size)

            // IN_FLIGHT UPDATE is not coalesced when a new UPDATE arrives mid-send
            val manager2 = createManager(clock = clock, transport = transport)
            manager = manager2
            assertEquals(EnqueueResult.ENQUEUED, manager2.enqueue("inflight-ent", MutationOp.UPDATE, """{"v":1}"""))
            manager2.syncNow()

            assertEquals(EnqueueResult.ENQUEUED, inFlightEnqueueResult)
            assertEquals(1, manager2.getPendingEntries().size)
            assertEquals("""{"v":2}""", manager2.getPendingEntries().single().payload)
        }

        @Test
        fun `at capacity 50 evicts oldest non-priority PENDING item while protecting priority greater than 0`() {
            val manager = createManager()

            // First 2 items are high-priority (must NOT be evicted)
            manager.enqueue("hi-1", MutationOp.CREATE, "{}", priority = 1)
            manager.enqueue("hi-2", MutationOp.CREATE, "{}", priority = 10)
            // Next item has negative priority (priority <= 0, so eligible for eviction)
            manager.enqueue("low-neg", MutationOp.CREATE, "{}", priority = -1)
            // Fill remaining 47 slots with priority 0
            for (i in 1..47) {
                assertEquals(EnqueueResult.ENQUEUED, manager.enqueue("norm-$i", MutationOp.CREATE, "{}", priority = 0))
            }
            assertEquals(50, manager.getPendingEntries().size)

            // 51st enqueue evicts "low-neg" (oldest priority <= 0 PENDING)
            assertEquals(EnqueueResult.ENQUEUED, manager.enqueue("new-51", MutationOp.CREATE, "{}", priority = 0))
            val entityIdsAfterFirstEvict = manager.getPendingEntries().map { it.entityId }
            assertEquals(50, entityIdsAfterFirstEvict.size)
            assertTrue("hi-1" in entityIdsAfterFirstEvict)
            assertTrue("hi-2" in entityIdsAfterFirstEvict)
            assertFalse("low-neg" in entityIdsAfterFirstEvict)
            assertEquals("new-51", entityIdsAfterFirstEvict.last())

            // 52nd enqueue evicts "norm-1"
            assertEquals(EnqueueResult.ENQUEUED, manager.enqueue("new-52", MutationOp.CREATE, "{}", priority = 5))
            val entityIdsAfterSecondEvict = manager.getPendingEntries().map { it.entityId }
            assertEquals(50, entityIdsAfterSecondEvict.size)
            assertFalse("norm-1" in entityIdsAfterSecondEvict)
            assertEquals("new-52", entityIdsAfterSecondEvict.last())
        }

        @Test
        fun `at capacity 50 returns REJECTED_FULL when all entries have priority greater than 0 and does not save`() {
            val storage = RecordingStorage()
            val manager = createManager(storage = storage)

            for (i in 1..50) {
                assertEquals(EnqueueResult.ENQUEUED, manager.enqueue("hi-$i", MutationOp.CREATE, "{}", priority = 1))
            }
            val savesBefore = storage.savedPendingSnapshots.size

            val result = manager.enqueue("overflow", MutationOp.CREATE, "{}", priority = 10)
            assertEquals(EnqueueResult.REJECTED_FULL, result)
            assertEquals(50, manager.getPendingEntries().size)
            assertEquals(savesBefore, storage.savedPendingSnapshots.size)
        }

        @Test
        fun `at capacity 50 coalescing existing PENDING UPDATE succeeds before capacity check`() {
            val manager = createManager()

            manager.enqueue("upd-1", MutationOp.UPDATE, """{"v":1}""", priority = 5)
            for (i in 2..50) {
                manager.enqueue("hi-$i", MutationOp.CREATE, "{}", priority = 5)
            }
            assertEquals(50, manager.getPendingEntries().size)

            val result = manager.enqueue("upd-1", MutationOp.UPDATE, """{"v":2}""", priority = 5)
            assertEquals(EnqueueResult.COALESCED, result)
            assertEquals(50, manager.getPendingEntries().size)
            assertEquals("""{"v":2}""", manager.getPendingEntries().first().payload)
        }

        @Test
        fun `at capacity 50 never evicts an IN_FLIGHT priority 0 item`() {
            lateinit var manager: LegacySyncManager
            var resultWhenAllProtected: EnqueueResult? = null
            var invoked = false

            val transport = ScriptedTransport {
                if (!invoked) {
                    invoked = true
                    // Currently 1 priority-0 item is IN_FLIGHT and 49 items are priority > 0 PENDING -> none evictable
                    resultWhenAllProtected = manager.enqueue("overflow", MutationOp.CREATE, "{}", priority = 0)
                }
                HttpSyncResponse(200, "OK")
            }

            val futureHighPriority = (1..49).map { i ->
                SyncEntry(
                    entryId = "hp-$i",
                    clientMutationId = "hpm-$i",
                    entityId = "hp-ent-$i",
                    op = MutationOp.CREATE,
                    payload = "{}",
                    priority = 10,
                    createdAt = 100L,
                    nextAttemptAt = 999_999L
                )
            }
            val normalItem = SyncEntry(
                entryId = "norm-inflight",
                clientMutationId = "nm-1",
                entityId = "norm-ent",
                op = MutationOp.CREATE,
                payload = "{}",
                priority = 0,
                createdAt = 100L,
                nextAttemptAt = 0L
            )
            val storage = RecordingStorage(initialPending = listOf(normalItem) + futureHighPriority)
            manager = createManager(clock = FakeClock(1_000L), storage = storage, transport = transport)

            manager.syncNow()
            assertEquals(EnqueueResult.REJECTED_FULL, resultWhenAllProtected)
        }
    }

    @Nested
    @DisplayName("Cancellation Semantics")
    inner class Cancellation {

        @Test
        fun `cancel returns false for unknown entryId without saving`() {
            val storage = RecordingStorage()
            val manager = createManager(storage = storage)

            assertFalse(manager.cancel("does-not-exist"))
            assertTrue(storage.savedPendingSnapshots.isEmpty())
        }

        @Test
        fun `cancel removes PENDING entry immediately and persists`() {
            val storage = RecordingStorage()
            val manager = createManager(storage = storage)
            manager.enqueue("e-1", MutationOp.CREATE, "{}")
            manager.enqueue("e-2", MutationOp.CREATE, "{}")
            val entryId = manager.getPendingEntries()[0].entryId
            val savesBefore = storage.savedPendingSnapshots.size

            assertTrue(manager.cancel(entryId))
            assertEquals(1, manager.getPendingEntries().size)
            assertEquals("e-2", manager.getPendingEntries().single().entityId)
            assertEquals(savesBefore + 1, storage.savedPendingSnapshots.size)
            assertEquals(1, storage.currentPending().size)
        }

        @Test
        fun `cancel during IN_FLIGHT silently drops item without callbacks or failure side effects`() {
            val storage = RecordingStorage()
            val listener = RecordingListener()
            lateinit var manager: LegacySyncManager
            var cancelReturned = false

            val transport = ScriptedTransport {
                val id = manager.getPendingEntries().single().entryId
                cancelReturned = manager.cancel(id)
                // Even a 500 response must be ignored for a cancelled in-flight entry
                HttpSyncResponse(500, "Server Error")
            }

            manager = createManager(storage = storage, transport = transport)
            manager.addListener(listener)
            manager.enqueue("e-1", MutationOp.CREATE, "{}")

            val summary = manager.syncNow()

            assertTrue(cancelReturned)
            // Quirk: processed is incremented before transport.send, but synced/retried/deadLettered stay 0
            assertEquals(
                SyncBatchSummary(
                    processed = 1,
                    synced = 0,
                    deduplicated = 0,
                    retried = 0,
                    deadLettered = 0,
                    abortedEarly = false,
                    abortReason = null
                ),
                summary
            )
            assertTrue(manager.getPendingEntries().isEmpty())
            assertTrue(manager.getDeadLetterEntries().isEmpty())
            assertTrue(storage.currentPending().isEmpty())
            assertEquals(0, manager.consecutiveServerFailures)
            assertNull(manager.lastErrorCode)
            assertTrue(listener.synced.isEmpty())
            assertTrue(listener.retried.isEmpty())
            assertTrue(listener.deadLettered.isEmpty())
            assertTrue(listener.authPaused.isEmpty())
        }

        @Test
        fun `item cancelled mid-batch by listener before its turn is skipped without calling transport`() {
            val transport = ScriptedTransport { HttpSyncResponse(200, "OK") }
            val manager = createManager(transport = transport)

            manager.enqueue("e-1", MutationOp.CREATE, "{}")
            manager.enqueue("e-2", MutationOp.CREATE, "{}")
            val secondId = manager.getPendingEntries()[1].entryId

            manager.addListener(object : SyncListener {
                override fun onItemSynced(entry: SyncEntry, deduplicated: Boolean) {
                    if (entry.entityId == "e-1") {
                        manager.cancel(secondId)
                    }
                }
            })

            val summary = manager.syncNow()

            assertEquals(SyncBatchSummary(1, 1, 0, 0, 0, false, null), summary)
            assertEquals(listOf("e-1"), transport.requests.map { it.entityId })
            assertTrue(manager.getPendingEntries().isEmpty())
        }
    }

    @Nested
    @DisplayName("Priority Ordering, Scheduling, and In-Flight Persistence")
    inner class PriorityOrderingAndScheduling {

        @Test
        fun `processes eligible items by descending priority with FIFO stability within equal priority`() {
            val transport = ScriptedTransport { HttpSyncResponse(200, "OK") }
            val manager = createManager(transport = transport)

            manager.enqueue("p0-first", MutationOp.CREATE, "{}", priority = 0)
            manager.enqueue("p5-first", MutationOp.CREATE, "{}", priority = 5)
            manager.enqueue("p-neg", MutationOp.CREATE, "{}", priority = -1)
            manager.enqueue("p0-second", MutationOp.CREATE, "{}", priority = 0)
            manager.enqueue("p5-second", MutationOp.CREATE, "{}", priority = 5)
            manager.enqueue("p10", MutationOp.CREATE, "{}", priority = 10)

            val summary = manager.syncNow()

            assertEquals(SyncBatchSummary(6, 6, 0, 0, 0, false, null), summary)
            assertEquals(
                listOf("p10", "p5-first", "p5-second", "p0-first", "p0-second", "p-neg"),
                transport.requests.map { it.entityId }
            )
        }

        @Test
        fun `respects nextAttemptAt boundary (includes equal to now, skips greater than now)`() {
            val clock = FakeClock(5_000L)
            val entries = listOf(
                SyncEntry("e-past", "m-1", "past", MutationOp.CREATE, "{}", createdAt = 1L, nextAttemptAt = 4_999L),
                SyncEntry("e-exact", "m-2", "exact", MutationOp.CREATE, "{}", createdAt = 2L, nextAttemptAt = 5_000L),
                SyncEntry("e-future", "m-3", "future", MutationOp.CREATE, "{}", createdAt = 3L, nextAttemptAt = 5_001L)
            )
            val storage = RecordingStorage(initialPending = entries)
            val transport = ScriptedTransport { HttpSyncResponse(200, "OK") }
            val manager = createManager(clock = clock, storage = storage, transport = transport)

            val summary = manager.syncNow()

            assertEquals(SyncBatchSummary(2, 2, 0, 0, 0, false, null), summary)
            assertEquals(listOf("past", "exact"), transport.requests.map { it.entityId })
            assertEquals(listOf("future"), manager.getPendingEntries().map { it.entityId })
        }

        @Test
        fun `persists IN_FLIGHT state before calling transport and skips IN_FLIGHT on re-entrant syncNow`() {
            val storage = RecordingStorage()
            lateinit var manager: LegacySyncManager
            var stateSeenInStorageDuringSend: EntryState? = null
            var reentrantSummary: SyncBatchSummary? = null

            val transport = ScriptedTransport { req ->
                if (req.entityId == "e-1") {
                    stateSeenInStorageDuringSend = storage.currentPending().first { it.entityId == "e-1" }.state
                    // Re-entrant syncNow should skip e-1 (which is IN_FLIGHT) and process e-2
                    reentrantSummary = manager.syncNow()
                }
                HttpSyncResponse(200, "OK")
            }

            manager = createManager(storage = storage, transport = transport)
            manager.enqueue("e-1", MutationOp.CREATE, """{"a":1}""")
            manager.enqueue("e-2", MutationOp.UPDATE, """{"a":2}""")

            val outerSummary = manager.syncNow()

            assertEquals(EntryState.IN_FLIGHT, stateSeenInStorageDuringSend)
            assertEquals(SyncBatchSummary(1, 1, 0, 0, 0, false, null), reentrantSummary)
            // Outer syncNow only processed e-1 because e-2 was already removed by the re-entrant call
            assertEquals(SyncBatchSummary(1, 1, 0, 0, 0, false, null), outerSummary)
            assertEquals(listOf("e-1", "e-2"), transport.requests.map { it.entityId })
        }

        @Test
        fun `sends exact HttpSyncRequest fields and does not process items enqueued mid-batch`() {
            lateinit var manager: LegacySyncManager
            val transport = ScriptedTransport { req ->
                if (req.entityId == "first") {
                    manager.enqueue("mid-batch", MutationOp.DELETE, null)
                }
                HttpSyncResponse(200, "OK")
            }
            val ids = SequentialIdGenerator("req")
            manager = createManager(ids = ids, transport = transport)
            manager.enqueue("first", MutationOp.CREATE, """{"x":42}""")

            val summary = manager.syncNow()

            assertEquals(SyncBatchSummary(1, 1, 0, 0, 0, false, null), summary)
            assertEquals(
                HttpSyncRequest(
                    clientMutationId = "req-2",
                    entityId = "first",
                    op = MutationOp.CREATE,
                    payload = """{"x":42}""",
                    isRetry = false
                ),
                transport.requests.single()
            )
            assertEquals(listOf("mid-batch"), manager.getPendingEntries().map { it.entityId })
        }

        @Test
        fun `syncNow on empty queue returns zero summary without invoking transport`() {
            val transport = ScriptedTransport()
            val manager = createManager(transport = transport)

            val summary = manager.syncNow()

            assertEquals(SyncBatchSummary(0, 0, 0, 0, 0, false, null), summary)
            assertTrue(transport.requests.isEmpty())
        }
    }

    @Nested
    @DisplayName("Success (2xx) and Lost-ACK Deduplication (409 ALREADY_APPLIED)")
    inner class SuccessAndDeduplication {

        @Test
        fun `2xx boundaries (200, 204, 299) remove entries, reset error state, and fire onItemSynced false`() {
            val responses = ArrayDeque(
                listOf(
                    HttpSyncResponse(500, "fail-1"),
                    HttpSyncResponse(200, "OK"),
                    HttpSyncResponse(204, ""),
                    HttpSyncResponse(299, "Edge")
                )
            )
            val transport = ScriptedTransport { responses.removeFirst() }
            val listener = RecordingListener()
            val manager = createManager(transport = transport)
            manager.addListener(listener)

            manager.enqueue("e-fail", MutationOp.CREATE, "{}", priority = 10)
            manager.enqueue("e-200", MutationOp.CREATE, "{}", priority = 3)
            manager.enqueue("e-204", MutationOp.UPDATE, "{}", priority = 2)
            manager.enqueue("e-299", MutationOp.DELETE, null, priority = 1)

            val summary = manager.syncNow()

            assertEquals(SyncBatchSummary(4, 3, 0, 1, 0, false, null), summary)
            assertEquals(0, manager.consecutiveServerFailures)
            assertNull(manager.lastErrorCode)
            assertEquals(listOf("e-fail"), manager.getPendingEntries().map { it.entityId })

            assertEquals(3, listener.synced.size)
            assertEquals(listOf("e-200", "e-204", "e-299"), listener.synced.map { it.first.entityId })
            assertTrue(listener.synced.all { !it.second })
            // Quirk: entry passed to onItemSynced still has state == IN_FLIGHT
            assertTrue(listener.synced.all { it.first.state == EntryState.IN_FLIGHT })
        }

        @Test
        fun `409 with ALREADY_APPLIED counts as both synced and deduplicated and resets server failure streak`() {
            val responses = ArrayDeque(
                listOf(
                    HttpSyncResponse(502, "Bad Gateway"),
                    HttpSyncResponse(409, "Conflict: ALREADY_APPLIED previously")
                )
            )
            val transport = ScriptedTransport { responses.removeFirst() }
            val listener = RecordingListener()
            val manager = createManager(transport = transport)
            manager.addListener(listener)

            manager.enqueue("e-502", MutationOp.CREATE, "{}", priority = 2)
            manager.enqueue("e-dup", MutationOp.CREATE, "{}", priority = 1)

            val summary = manager.syncNow()

            assertEquals(SyncBatchSummary(2, 1, 1, 1, 0, false, null), summary)
            assertEquals(0, manager.consecutiveServerFailures)
            assertNull(manager.lastErrorCode)
            assertEquals(1, listener.synced.size)
            assertEquals("e-dup", listener.synced[0].first.entityId)
            assertTrue(listener.synced[0].second)
        }
    }

    @Nested
    @DisplayName("Authentication Pause (401) and Refresh")
    inner class AuthPauseAndRefresh {

        @Test
        fun `401 pauses immediately, keeps item PENDING without consuming attempts, and aborts batch`() {
            val storage = RecordingStorage()
            val listener = RecordingListener()
            val transport = ScriptedTransport { HttpSyncResponse(401, "Unauthorized") }
            val manager = createManager(storage = storage, transport = transport)
            manager.addListener(listener)

            manager.enqueue("e-1", MutationOp.CREATE, "{}")
            manager.enqueue("e-2", MutationOp.CREATE, "{}")

            val summary = manager.syncNow()

            assertEquals(SyncBatchSummary(1, 0, 0, 0, 0, true, "AUTH_401"), summary)
            assertTrue(manager.isPausedForAuth)
            assertEquals(401, manager.lastErrorCode)
            assertEquals(0, manager.consecutiveServerFailures)
            assertEquals(1, transport.requests.size)

            val pending = manager.getPendingEntries()
            assertEquals(2, pending.size)
            assertEquals(EntryState.PENDING, pending[0].state)
            assertEquals(0, pending[0].attempts)
            assertFalse(pending[0].isRetry)
            assertEquals(0L, pending[0].nextAttemptAt)
            assertNull(pending[0].lastError)
            assertEquals(EntryState.PENDING, storage.currentPending()[0].state)

            assertEquals(1, listener.authPaused.size)
            assertEquals("e-1", listener.authPaused[0].entityId)

            // Subsequent syncNow while paused aborts immediately without calling transport
            val pausedSummary = manager.syncNow()
            assertEquals(SyncBatchSummary(0, 0, 0, 0, 0, true, "AUTH_PAUSED"), pausedSummary)
            assertEquals(1, transport.requests.size)
        }

        @Test
        fun `onAuthRefreshed unpauses, resets nextAttemptAt for PENDING entries only, and persists`() {
            val clock = FakeClock(1_000L)
            val storage = RecordingStorage()
            var callCount = 0
            lateinit var manager: LegacySyncManager

            val transport = ScriptedTransport {
                callCount++
                when (callCount) {
                    1 -> HttpSyncResponse(429, "Slow down", retryAfterSeconds = 60)
                    2 -> HttpSyncResponse(401, "Expired")
                    else -> HttpSyncResponse(200, "OK")
                }
            }
            manager = createManager(clock = clock, storage = storage, transport = transport)
            manager.enqueue("e-rate-limited", MutationOp.CREATE, "{}")
            manager.enqueue("e-auth-fail", MutationOp.CREATE, "{}")

            manager.syncNow()
            assertTrue(manager.isPausedForAuth)
            assertEquals(61_000L, manager.getPendingEntries()[0].nextAttemptAt)

            // onAuthRefreshed resets even previously backed-off PENDING items to nextAttemptAt = 0L
            manager.onAuthRefreshed()
            assertFalse(manager.isPausedForAuth)
            assertTrue(manager.getPendingEntries().all { it.nextAttemptAt == 0L })
            assertTrue(storage.currentPending().all { it.nextAttemptAt == 0L })

            // Both items are now immediately eligible at clock=1_000L
            val resumedSummary = manager.syncNow()
            assertEquals(SyncBatchSummary(2, 2, 0, 0, 0, false, null), resumedSummary)
            assertTrue(manager.getPendingEntries().isEmpty())
        }

        @Test
        fun `onAuthRefreshed leaves IN_FLIGHT entry nextAttemptAt untouched`() {
            val clock = FakeClock(5_000L)
            val entry = SyncEntry(
                entryId = "e-1",
                clientMutationId = "m-1",
                entityId = "ent-1",
                op = MutationOp.CREATE,
                payload = "{}",
                createdAt = 100L,
                nextAttemptAt = 2_000L
            )
            val storage = RecordingStorage(initialPending = listOf(entry))
            lateinit var manager: LegacySyncManager
            var nextAttemptDuringSend: Long? = null

            val transport = ScriptedTransport {
                manager.onAuthRefreshed()
                nextAttemptDuringSend = manager.getPendingEntries().single().nextAttemptAt
                HttpSyncResponse(200, "OK")
            }

            manager = createManager(clock = clock, storage = storage, transport = transport)
            manager.syncNow()

            assertEquals(2_000L, nextAttemptDuringSend)
        }
    }

    @Nested
    @DisplayName("Rate Limiting (429)")
    inner class RateLimiting429 {

        @Test
        fun `honors uncapped positive Retry-After, defaults to 5s for null, zero, or negative, and uses post-send clock`() {
            val clock = FakeClock(10_000L)
            val responses = ArrayDeque(
                listOf(
                    HttpSyncResponse(429, "limit", retryAfterSeconds = 120L),
                    HttpSyncResponse(429, "limit", retryAfterSeconds = null),
                    HttpSyncResponse(429, "limit", retryAfterSeconds = 0L),
                    HttpSyncResponse(429, "limit", retryAfterSeconds = -5L)
                )
            )
            val transport = ScriptedTransport {
                clock.tick(250L) // simulate send duration so currentNow != initial now
                responses.removeFirst()
            }
            val listener = RecordingListener()
            val manager = createManager(clock = clock, transport = transport)
            manager.addListener(listener)

            manager.enqueue("r-120", MutationOp.CREATE, "{}")
            manager.enqueue("r-null", MutationOp.CREATE, "{}")
            manager.enqueue("r-zero", MutationOp.CREATE, "{}")
            manager.enqueue("r-neg", MutationOp.CREATE, "{}")

            val summary = manager.syncNow()

            // Batch does not abort on 429; consecutiveServerFailures stays 0
            assertEquals(SyncBatchSummary(4, 0, 0, 4, 0, false, null), summary)
            assertEquals(0, manager.consecutiveServerFailures)
            assertEquals(429, manager.lastErrorCode)

            val pending = manager.getPendingEntries()
            assertEquals(10_250L + 120_000L, pending[0].nextAttemptAt)
            assertEquals(10_500L + 5_000L, pending[1].nextAttemptAt)
            assertEquals(10_750L + 5_000L, pending[2].nextAttemptAt)
            assertEquals(11_000L + 5_000L, pending[3].nextAttemptAt)
            assertTrue(pending.all { it.state == EntryState.PENDING && it.isRetry && it.attempts == 0 && it.lastError == "HTTP_429" })

            assertEquals(listOf(120_000L, 5_000L, 5_000L, 5_000L), listener.retried.map { it.second })
            assertTrue(listener.retried.all { it.third == 429 })
        }

        @Test
        fun `repeated 429 responses never consume retry attempts and never dead-letter`() {
            val clock = FakeClock(1_000L)
            val transport = ScriptedTransport { HttpSyncResponse(429, "limit", retryAfterSeconds = 1L) }
            val manager = createManager(clock = clock, transport = transport)

            manager.enqueue("e-1", MutationOp.CREATE, "{}")

            repeat(6) {
                val summary = manager.syncNow()
                assertEquals(SyncBatchSummary(1, 0, 0, 1, 0, false, null), summary)
                clock.tick(1_000L)
            }

            assertEquals(1, manager.getPendingEntries().size)
            assertEquals(0, manager.getPendingEntries().single().attempts)
            assertTrue(manager.getDeadLetterEntries().isEmpty())
        }
    }

    @Nested
    @DisplayName("Permanent Client Errors (4xx)")
    inner class PermanentClientErrors4xx {

        @Test
        fun `400, 409 without ALREADY_APPLIED, and 499 dead-letter immediately without stopping batch`() {
            val clock = FakeClock(20_000L)
            val responses = ArrayDeque(
                listOf(
                    HttpSyncResponse(400, "Bad Request"),
                    HttpSyncResponse(409, "VERSION_CONFLICT"),
                    HttpSyncResponse(499, "Client Closed"),
                    HttpSyncResponse(200, "OK")
                )
            )
            val storage = RecordingStorage()
            val transport = ScriptedTransport {
                clock.tick(100L)
                responses.removeFirst()
            }
            val listener = RecordingListener()
            val manager = createManager(clock = clock, storage = storage, transport = transport)
            manager.addListener(listener)

            manager.enqueue("e-400", MutationOp.CREATE, "{}")
            manager.enqueue("e-409", MutationOp.UPDATE, "{}")
            manager.enqueue("e-499", MutationOp.DELETE, null)
            manager.enqueue("e-ok", MutationOp.CREATE, "{}")

            val summary = manager.syncNow()

            assertEquals(SyncBatchSummary(4, 1, 0, 0, 3, false, null), summary)
            assertEquals(0, manager.consecutiveServerFailures)
            assertNull(manager.lastErrorCode) // cleared by final 200
            assertTrue(manager.getPendingEntries().isEmpty())

            val dead = manager.getDeadLetterEntries()
            assertEquals(3, dead.size)
            assertEquals("CLIENT_ERROR_400", dead[0].reason)
            assertEquals("HTTP_400", dead[0].entry.lastError)
            assertEquals(20_100L, dead[0].failedAt)
            assertEquals(EntryState.IN_FLIGHT, dead[0].entry.state)

            assertEquals("CLIENT_ERROR_409", dead[1].reason)
            assertEquals("HTTP_409", dead[1].entry.lastError)
            assertEquals(20_200L, dead[1].failedAt)

            assertEquals("CLIENT_ERROR_499", dead[2].reason)
            assertEquals("HTTP_499", dead[2].entry.lastError)
            assertEquals(20_300L, dead[2].failedAt)

            assertEquals(dead, storage.currentDeadLetters())
            assertEquals(dead, listener.deadLettered)
        }

        @Test
        fun `4xx sets lastErrorCode and neither increments nor resets consecutiveServerFailures`() {
            val responses = ArrayDeque(
                listOf(
                    HttpSyncResponse(500, "err"),
                    HttpSyncResponse(404, "not found"),
                    HttpSyncResponse(503, "err"),
                    HttpSyncResponse(200, "never reached")
                )
            )
            val transport = ScriptedTransport { responses.removeFirst() }
            val manager = createManager(transport = transport)

            manager.enqueue("e-1", MutationOp.CREATE, "{}")
            manager.enqueue("e-2", MutationOp.CREATE, "{}")
            manager.enqueue("e-3", MutationOp.CREATE, "{}")
            manager.enqueue("e-4", MutationOp.CREATE, "{}")

            val summary = manager.syncNow()

            // e-1 (500) -> streak=1; e-2 (404) -> dead-letter, streak still 1; e-3 (503) -> streak=2 -> CIRCUIT_BREAKER
            assertEquals(SyncBatchSummary(3, 0, 0, 2, 1, true, "CIRCUIT_BREAKER"), summary)
            assertEquals(2, manager.consecutiveServerFailures)
            assertEquals(503, manager.lastErrorCode)
            assertEquals(listOf("e-1", "e-2", "e-3"), transport.requests.map { it.entityId })
        }
    }

    @Nested
    @DisplayName("Transient Failures (5xx, 3xx, Timeouts, Exceptions), Exponential Backoff, and Circuit Breaker")
    inner class TransientFailuresRetriesAndCircuitBreaker {

        @Test
        fun `5xx applies exponential backoff (1s, 2s, 4s) and dead-letters on 4th failure (off-by-one max retries)`() {
            val clock = FakeClock(1_000L)
            val storage = RecordingStorage()
            val transport = ScriptedTransport { HttpSyncResponse(503, "Service Unavailable") }
            val listener = RecordingListener()
            val manager = createManager(clock = clock, storage = storage, transport = transport)
            manager.addListener(listener)

            manager.enqueue("e-1", MutationOp.CREATE, "{}")

            // Attempt 1 -> retry in 1_000ms
            val s1 = manager.syncNow()
            assertEquals(SyncBatchSummary(1, 0, 0, 1, 0, false, null), s1)
            assertEquals(1, manager.getPendingEntries().single().attempts)
            assertEquals(2_000L, manager.getPendingEntries().single().nextAttemptAt)
            assertEquals("HTTP_503", manager.getPendingEntries().single().lastError)
            assertEquals(503, manager.lastErrorCode)
            assertFalse(transport.requests[0].isRetry)

            // Attempt 2 -> retry in 2_000ms, AND trips circuit breaker (consecutiveServerFailures == 2)
            clock.tick(1_000L)
            val s2 = manager.syncNow()
            assertEquals(SyncBatchSummary(1, 0, 0, 1, 0, true, "CIRCUIT_BREAKER"), s2)
            assertEquals(2, manager.getPendingEntries().single().attempts)
            assertEquals(4_000L, manager.getPendingEntries().single().nextAttemptAt)
            assertTrue(transport.requests[1].isRetry)

            // Attempt 3 -> retry in 4_000ms
            clock.tick(2_000L)
            val s3 = manager.syncNow()
            assertEquals(SyncBatchSummary(1, 0, 0, 1, 0, true, "CIRCUIT_BREAKER"), s3)
            assertEquals(3, manager.getPendingEntries().single().attempts)
            assertEquals(8_000L, manager.getPendingEntries().single().nextAttemptAt)

            // Attempt 4 -> attempts becomes 4 (> 3) -> dead-lettered AND circuit breaker still tripped
            clock.tick(4_000L)
            val s4 = manager.syncNow()
            assertEquals(SyncBatchSummary(1, 0, 0, 0, 1, true, "CIRCUIT_BREAKER"), s4)
            assertTrue(manager.getPendingEntries().isEmpty())

            val dead = manager.getDeadLetterEntries().single()
            assertEquals("MAX_RETRIES_HTTP_503", dead.reason)
            assertEquals("MAX_RETRIES_HTTP_503", dead.entry.lastError)
            assertEquals(4, dead.entry.attempts)
            assertEquals(8_000L, dead.failedAt)
            assertEquals(dead, storage.currentDeadLetters().single())

            assertEquals(listOf(1_000L, 2_000L, 4_000L), listener.retried.map { it.second })
            assertTrue(listener.retried.all { it.third == 503 })
            assertEquals(listOf(dead), listener.deadLettered)
        }

        @Test
        fun `timedOut responses (regardless of statusCode) and thrown exceptions follow timeout path and dead-letter with MAX_RETRIES_TIMEOUT`() {
            val clock = FakeClock(1_000L)
            val responses = ArrayDeque<() -> HttpSyncResponse>(
                listOf(
                    // timedOut = true with 200 must NOT succeed
                    { HttpSyncResponse(200, "OK", timedOut = true) },
                    // timedOut = true with 409 ALREADY_APPLIED / 401 / 429 / 400 must NOT match those branches
                    { HttpSyncResponse(409, "ALREADY_APPLIED", timedOut = true) },
                    // Exception with message
                    { throw RuntimeException("Socket closed") },
                    // Exception with null message (hits ?: "NETWORK_ERROR")
                    { throw RuntimeException() }
                )
            )
            val transport = ScriptedTransport { responses.removeFirst().invoke() }
            val listener = RecordingListener()
            val manager = createManager(clock = clock, transport = transport)
            manager.addListener(listener)

            manager.enqueue("e-timeout", MutationOp.CREATE, "{}")

            // Attempt 1 (timedOut=true, status 200)
            manager.syncNow()
            assertNull(manager.lastErrorCode)
            assertEquals("TIMEOUT", manager.getPendingEntries().single().lastError)
            assertNull(listener.retried[0].third)

            // Attempt 2 (timedOut=true, status 409 ALREADY_APPLIED)
            clock.tick(1_000L)
            manager.syncNow()
            assertNull(manager.lastErrorCode)
            assertEquals("TIMEOUT", manager.getPendingEntries().single().lastError)

            // Attempt 3 (exception with message)
            clock.tick(2_000L)
            manager.syncNow()
            assertNull(manager.lastErrorCode)
            assertEquals("TIMEOUT", manager.getPendingEntries().single().lastError)

            // Attempt 4 (exception with null message) -> dead-letters
            clock.tick(4_000L)
            val s4 = manager.syncNow()
            assertEquals(SyncBatchSummary(1, 0, 0, 0, 1, true, "CIRCUIT_BREAKER"), s4)
            assertNull(manager.lastErrorCode)
            val dead = manager.getDeadLetterEntries().single()
            assertEquals("MAX_RETRIES_TIMEOUT", dead.reason)
            assertEquals("MAX_RETRIES_TIMEOUT", dead.entry.lastError)
        }

        @Test
        fun `non-2xx non-4xx status codes like 302 and 100 fall through to server failure retry branch`() {
            val responses = ArrayDeque(
                listOf(
                    HttpSyncResponse(302, "Found"),
                    HttpSyncResponse(100, "Continue")
                )
            )
            val transport = ScriptedTransport { responses.removeFirst() }
            val manager = createManager(transport = transport)
            manager.enqueue("e-302", MutationOp.CREATE, "{}")
            manager.enqueue("e-100", MutationOp.CREATE, "{}")

            val summary = manager.syncNow()

            assertEquals(SyncBatchSummary(2, 0, 0, 2, 0, true, "CIRCUIT_BREAKER"), summary)
            assertEquals("HTTP_302", manager.getPendingEntries()[0].lastError)
            assertEquals("HTTP_100", manager.getPendingEntries()[1].lastError)
            assertEquals(100, manager.lastErrorCode)
        }

        @Test
        fun `circuit breaker trips on 2nd consecutive failure in same batch, persists across batches, and resets on success`() {
            val clock = FakeClock(1_000L)
            val responses = ArrayDeque(
                listOf(
                    // Batch 1: 1 failure -> no abort
                    HttpSyncResponse(500, "err"),
                    // Batch 2: 1st item fails -> streak hits 2 -> immediate abort before 2nd item
                    HttpSyncResponse(502, "err"),
                    // Batch 3: streak is 2, but entry still runs; succeeds -> streak resets to 0, batch continues
                    HttpSyncResponse(200, "OK"),
                    HttpSyncResponse(200, "OK")
                )
            )
            val transport = ScriptedTransport { responses.removeFirst() }
            val manager = createManager(clock = clock, transport = transport)

            manager.enqueue("e-1", MutationOp.CREATE, "{}")
            val b1 = manager.syncNow()
            assertEquals(SyncBatchSummary(1, 0, 0, 1, 0, false, null), b1)
            assertEquals(1, manager.consecutiveServerFailures)

            // Enqueue two more items before e-1's backoff expires
            manager.enqueue("e-2", MutationOp.CREATE, "{}")
            manager.enqueue("e-3", MutationOp.CREATE, "{}")

            val b2 = manager.syncNow()
            assertEquals(SyncBatchSummary(1, 0, 0, 1, 0, true, "CIRCUIT_BREAKER"), b2)
            assertEquals(2, manager.consecutiveServerFailures)
            assertEquals(listOf("e-1", "e-2"), transport.requests.map { it.entityId })

            // Batch 3: e-3 is immediately eligible (e-1 & e-2 backed off until 2000L); advance clock so e-1 & e-3 run
            // Actually leave clock at 1_000L? Let's enqueue e-4 so 2 items are eligible and verify both run after reset!
            manager.enqueue("e-4", MutationOp.CREATE, "{}")
            val b3 = manager.syncNow()
            assertEquals(SyncBatchSummary(2, 2, 0, 0, 0, false, null), b3)
            assertEquals(0, manager.consecutiveServerFailures)
            assertNull(manager.lastErrorCode)
        }

        @Test
        fun `timedOut with 401, 429, or 400 does not trigger auth pause, rate limit, or client dead-letter`() {
            val clock = FakeClock(1_000L)
            val responses = ArrayDeque(
                listOf(
                    HttpSyncResponse(401, "Unauthorized", timedOut = true),
                    HttpSyncResponse(429, "Too Many", retryAfterSeconds = 60, timedOut = true),
                    HttpSyncResponse(400, "Bad", timedOut = true)
                )
            )
            val transport = ScriptedTransport { responses.removeFirst() }
            val manager = createManager(clock = clock, transport = transport)

            manager.enqueue("e-1", MutationOp.CREATE, "{}")
            manager.enqueue("e-2", MutationOp.CREATE, "{}")
            manager.enqueue("e-3", MutationOp.CREATE, "{}")

            val s1 = manager.syncNow()
            // First two fail as timeouts -> circuit breaker trips after 2nd
            assertEquals(SyncBatchSummary(2, 0, 0, 2, 0, true, "CIRCUIT_BREAKER"), s1)
            assertFalse(manager.isPausedForAuth)
            assertEquals(2_000L, manager.getPendingEntries()[0].nextAttemptAt)
            assertEquals(2_000L, manager.getPendingEntries()[1].nextAttemptAt) // NOT 61_000L

            // 3rd item (timedOut=true with 400) retries as TIMEOUT rather than dead-lettering
            val s2 = manager.syncNow()
            assertEquals(SyncBatchSummary(1, 0, 0, 1, 0, true, "CIRCUIT_BREAKER"), s2)
            assertTrue(manager.getDeadLetterEntries().isEmpty())
            assertEquals("TIMEOUT", manager.getPendingEntries()[2].lastError)
        }
    }

    @Nested
    @DisplayName("Listener Registration, Exception Isolation, and Snapshot Semantics")
    inner class ListenerSemantics {

        @Test
        fun `addListener deduplicates and removeListener unsubscribes safely`() {
            val transport = ScriptedTransport { HttpSyncResponse(200, "OK") }
            val listener = RecordingListener()
            val manager = createManager(transport = transport)

            manager.addListener(listener)
            manager.addListener(listener) // duplicate ignored
            manager.enqueue("e-1", MutationOp.CREATE, "{}")
            manager.syncNow()
            assertEquals(1, listener.synced.size)

            manager.removeListener(listener)
            manager.removeListener(listener) // removing absent listener is a no-op
            manager.enqueue("e-2", MutationOp.CREATE, "{}")
            manager.syncNow()
            assertEquals(1, listener.synced.size)
        }

        @Test
        fun `listener exception is swallowed and subsequent listeners and sync loop continue`() {
            val transport = ScriptedTransport { HttpSyncResponse(200, "OK") }
            val manager = createManager(transport = transport)
            val healthyListener = RecordingListener()

            manager.addListener(object : SyncListener {
                override fun onItemSynced(entry: SyncEntry, deduplicated: Boolean) {
                    throw IllegalStateException("UI crashed")
                }
            })
            manager.addListener(healthyListener)

            manager.enqueue("e-1", MutationOp.CREATE, "{}")
            manager.enqueue("e-2", MutationOp.CREATE, "{}")

            val summary = manager.syncNow()

            assertEquals(SyncBatchSummary(2, 2, 0, 0, 0, false, null), summary)
            assertEquals(listOf("e-1", "e-2"), healthyListener.synced.map { it.first.entityId })
        }

        @Test
        fun `listener modifying listener list during callback uses snapshot semantics without ConcurrentModificationException`() {
            val transport = ScriptedTransport { HttpSyncResponse(200, "OK") }
            val manager = createManager(transport = transport)
            val lateAdded = RecordingListener()
            val removedDuringCallback = RecordingListener()

            val mutatingListener = object : SyncListener {
                override fun onItemSynced(entry: SyncEntry, deduplicated: Boolean) {
                    manager.removeListener(removedDuringCallback)
                    manager.addListener(lateAdded)
                }
            }

            manager.addListener(mutatingListener)
            manager.addListener(removedDuringCallback)
            manager.enqueue("e-1", MutationOp.CREATE, "{}")
            manager.enqueue("e-2", MutationOp.CREATE, "{}")

            manager.syncNow()

            // For e-1: snapshot already contained removedDuringCallback, did not contain lateAdded
            // For e-2: removedDuringCallback was removed, lateAdded was added
            assertEquals(listOf("e-1"), removedDuringCallback.synced.map { it.first.entityId })
            assertEquals(listOf("e-2"), lateAdded.synced.map { it.first.entityId })
        }
    }

    @Nested
    @DisplayName("Step 4 Audit Gap Pins (Cross-Agent Review)")
    inner class AuditGapPins {

        @Test
        fun `cancelled in-flight 401 does not pause auth and cancelled in-flight 200 does not reset server failure streak`() {
            val clock = FakeClock(1_000L)
            val storage = RecordingStorage()
            lateinit var manager: LegacySyncManager
            var call = 0
            val transport = ScriptedTransport { req ->
                call++
                when (call) {
                    1 -> HttpSyncResponse(500, "ERR") // sets consecutiveServerFailures = 1
                    2 -> {
                        val id = manager.getPendingEntries().first { it.entityId == req.entityId }.entryId
                        assertTrue(manager.cancel(id))
                        HttpSyncResponse(200, "OK") // cancelled before classification -> must NOT reset failure streak
                    }
                    else -> {
                        val id = manager.getPendingEntries().first { it.entityId == req.entityId }.entryId
                        assertTrue(manager.cancel(id))
                        HttpSyncResponse(401, "UNAUTHORIZED") // cancelled before classification -> must NOT pause auth
                    }
                }
            }
            manager = createManager(clock = clock, storage = storage, transport = transport)
            val listener = RecordingListener()
            manager.addListener(listener)

            manager.enqueue("e-fail", MutationOp.CREATE, "{}")
            manager.enqueue("e-cancel-200", MutationOp.CREATE, "{}")
            manager.enqueue("e-cancel-401", MutationOp.CREATE, "{}")

            val summary = manager.syncNow()

            assertEquals(3, summary.processed)
            assertEquals(0, summary.synced)
            assertEquals(1, summary.retried)
            assertFalse(manager.isPausedForAuth)
            assertEquals(1, manager.consecutiveServerFailures)
            assertTrue(listener.synced.isEmpty())
            assertTrue(listener.authPaused.isEmpty())
        }

        @Test
        fun `mid-batch coalescing of a not-yet-processed candidate sends updated payload and rotated clientMutationId`() {
            val storage = RecordingStorage()
            val transport = ScriptedTransport { HttpSyncResponse(200, "OK") }
            val manager = createManager(storage = storage, transport = transport)

            manager.enqueue("e-1", MutationOp.CREATE, """{"step":1}""")
            manager.enqueue("e-2", MutationOp.UPDATE, """{"v":"stale"}""")
            val originalMutationId = manager.getPendingEntries()[1].clientMutationId

            manager.addListener(object : SyncListener {
                override fun onItemSynced(entry: SyncEntry, deduplicated: Boolean) {
                    if (entry.entityId == "e-1") {
                        assertEquals(EnqueueResult.COALESCED, manager.enqueue("e-2", MutationOp.UPDATE, """{"v":"fresh"}"""))
                    }
                }
            })

            val summary = manager.syncNow()

            assertEquals(2, summary.synced)
            assertEquals(2, transport.requests.size)
            assertEquals("""{"v":"fresh"}""", transport.requests[1].payload)
            assertNotEquals(originalMutationId, transport.requests[1].clientMutationId)
        }

        @Test
        fun `storage is persisted BEFORE success, retry, dead-letter, and auth-paused callbacks fire`() {
            val storage = RecordingStorage()
            var mode = 200
            val transport = ScriptedTransport { HttpSyncResponse(mode) }
            val manager = createManager(storage = storage, transport = transport)
            val observedPendingCounts = mutableMapOf<String, Int>()
            var observedDeadLettersOnCallback = -1

            manager.addListener(object : SyncListener {
                override fun onItemSynced(entry: SyncEntry, deduplicated: Boolean) {
                    observedPendingCounts["synced"] = storage.currentPending().size
                }

                override fun onItemRetryScheduled(entry: SyncEntry, delayMs: Long, statusCode: Int?) {
                    observedPendingCounts["retried"] = storage.currentPending().count { it.state == EntryState.PENDING }
                }

                override fun onItemDeadLettered(deadLetter: DeadLetterEntry) {
                    observedPendingCounts["deadLetterPending"] = storage.currentPending().size
                    observedDeadLettersOnCallback = storage.currentDeadLetters().size
                }

                override fun onAuthPaused(entry: SyncEntry) {
                    observedPendingCounts["authPausedPending"] = storage.currentPending().count { it.state == EntryState.PENDING }
                }
            })

            // 1. Success
            mode = 200
            manager.enqueue("e-ok", MutationOp.CREATE, "{}")
            manager.syncNow()
            assertEquals(0, observedPendingCounts["synced"])

            // 2. Retry (429)
            mode = 429
            manager.enqueue("e-429", MutationOp.CREATE, "{}")
            manager.syncNow()
            assertEquals(1, observedPendingCounts["retried"])
            manager.cancel(manager.getPendingEntries().first().entryId)

            // 3. Dead-letter (422)
            mode = 422
            manager.enqueue("e-422", MutationOp.CREATE, "{}")
            manager.syncNow()
            assertEquals(0, observedPendingCounts["deadLetterPending"])
            assertEquals(1, observedDeadLettersOnCallback)

            // 4. Auth paused (401)
            mode = 401
            manager.enqueue("e-401", MutationOp.CREATE, "{}")
            manager.syncNow()
            assertEquals(1, observedPendingCounts["authPausedPending"])
        }

        @Test
        fun `MAX_RETRIES dead-letter preserves IN_FLIGHT state and stale nextAttemptAt`() {
            val clock = FakeClock(10_000L)
            val storage = RecordingStorage(
                initialPending = listOf(
                    SyncEntry(
                        entryId = "e-max",
                        clientMutationId = "m-max",
                        entityId = "order-max",
                        op = MutationOp.CREATE,
                        payload = "{}",
                        createdAt = 1_000L,
                        state = EntryState.PENDING,
                        attempts = 3,
                        nextAttemptAt = 9_500L,
                        isRetry = true
                    )
                )
            )
            val transport = ScriptedTransport { HttpSyncResponse(503, "DOWN") }
            val manager = createManager(clock = clock, storage = storage, transport = transport)

            val summary = manager.syncNow()

            assertEquals(1, summary.deadLettered)
            val dl = manager.getDeadLetterEntries().single()
            assertEquals("MAX_RETRIES_HTTP_503", dl.reason)
            assertEquals(EntryState.IN_FLIGHT, dl.entry.state)
            assertEquals(9_500L, dl.entry.nextAttemptAt)
            assertEquals(4, dl.entry.attempts)
        }

        @Test
        fun `corrupt persisted negative attempts triggers shl masking and hits 30_000ms backoff cap`() {
            val clock = FakeClock(1_000L)
            val storage = RecordingStorage(
                initialPending = listOf(
                    SyncEntry(
                        entryId = "e-corrupt",
                        clientMutationId = "m-corrupt",
                        entityId = "order-corrupt",
                        op = MutationOp.CREATE,
                        payload = "{}",
                        createdAt = 500L,
                        state = EntryState.PENDING,
                        attempts = -59, // after +1 => -58; (-59) low 6 bits = 5 => 1L shl 5 = 32 => 32_000ms capped to 30_000ms
                        nextAttemptAt = 0L
                    )
                )
            )
            val transport = ScriptedTransport { HttpSyncResponse(500, "ERR") }
            val manager = createManager(clock = clock, storage = storage, transport = transport)

            val summary = manager.syncNow()

            assertEquals(1, summary.retried)
            val pending = manager.getPendingEntries().single()
            assertEquals(1_000L + 30_000L, pending.nextAttemptAt)
        }

        @Test
        fun `reentrant listener mutating manager state causes listener 2 to observe updated lastErrorCode on retry`() {
            val clock = FakeClock(1_000L)
            val storage = RecordingStorage()
            var call = 0
            val transport = ScriptedTransport {
                call++
                if (call == 1) HttpSyncResponse(503, "TEMP") else HttpSyncResponse(404, "NOT_FOUND")
            }
            val manager = createManager(clock = clock, storage = storage, transport = transport)
            val listener2Codes = mutableListOf<Int?>()

            manager.addListener(object : SyncListener {
                override fun onItemRetryScheduled(entry: SyncEntry, delayMs: Long, statusCode: Int?) {
                    if (entry.entityId == "e-1") {
                        manager.enqueue("e-reentrant", MutationOp.CREATE, "{}")
                        manager.syncNow()
                    }
                }
            })
            manager.addListener(object : SyncListener {
                override fun onItemRetryScheduled(entry: SyncEntry, delayMs: Long, statusCode: Int?) {
                    listener2Codes.add(statusCode)
                }
            })

            manager.enqueue("e-1", MutationOp.CREATE, "{}")
            manager.syncNow()

            // Legacy re-reads manager.lastErrorCode per listener invocation
            assertEquals(listOf(404), listener2Codes)
        }

        @Test
        fun `validation checks blank entityId before null payload, eviction emits no callback, and non-sync listener throws are swallowed`() {
            val storage = RecordingStorage()
            var mode = 422
            val transport = ScriptedTransport { HttpSyncResponse(mode) }
            val manager = createManager(storage = storage, transport = transport)
            val recorder = RecordingListener()

            // Validation order: blank entityId checked before null payload
            val ex = assertThrows(IllegalArgumentException::class.java) {
                manager.enqueue("   ", MutationOp.CREATE, null)
            }
            assertTrue(ex.message!!.contains("entityId"))

            // Eviction emits no listener callbacks
            manager.addListener(recorder)
            repeat(51) { idx ->
                manager.enqueue("item-$idx", MutationOp.CREATE, "{}")
            }
            assertTrue(recorder.synced.isEmpty())
            assertTrue(recorder.retried.isEmpty())
            assertTrue(recorder.deadLettered.isEmpty())
            assertTrue(recorder.authPaused.isEmpty())

            // Throwing listener on dead-letter, retry, and authPaused does not break subsequent listeners
            val m2 = createManager(storage = RecordingStorage(), transport = transport)
            val healthy = RecordingListener()
            m2.addListener(object : SyncListener {
                override fun onItemDeadLettered(deadLetter: DeadLetterEntry) { throw RuntimeException("boom") }
                override fun onItemRetryScheduled(entry: SyncEntry, delayMs: Long, statusCode: Int?) { throw RuntimeException("boom") }
                override fun onAuthPaused(entry: SyncEntry) { throw RuntimeException("boom") }
            })
            m2.addListener(healthy)

            mode = 422
            m2.enqueue("dl-1", MutationOp.CREATE, "{}")
            m2.syncNow()
            assertEquals(1, healthy.deadLettered.size)

            mode = 429
            m2.enqueue("r-1", MutationOp.CREATE, "{}")
            m2.syncNow()
            assertEquals(1, healthy.retried.size)
            m2.cancel(m2.getPendingEntries().first().entryId)

            mode = 401
            m2.enqueue("a-1", MutationOp.CREATE, "{}")
            m2.syncNow()
            assertEquals(1, healthy.authPaused.size)
        }
    }
}
