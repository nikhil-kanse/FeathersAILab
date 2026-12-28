package com.feathersailab.sync

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test

class SyncResponseClassifierTest {

    private val classifier = SyncResponseClassifier()

    @Test
    fun `classifies 2xx responses as Succeeded`() {
        assertEquals(SyncOutcome.Succeeded, classifier.classify(HttpSyncResponse(statusCode = 200)))
        assertEquals(SyncOutcome.Succeeded, classifier.classify(HttpSyncResponse(statusCode = 201)))
        assertEquals(SyncOutcome.Succeeded, classifier.classify(HttpSyncResponse(statusCode = 204)))
        assertEquals(SyncOutcome.Succeeded, classifier.classify(HttpSyncResponse(statusCode = 299)))
    }

    @Test
    fun `classifies 409 containing ALREADY_APPLIED as Deduplicated`() {
        val resp = HttpSyncResponse(statusCode = 409, body = """{"error":"ALREADY_APPLIED"}""")
        assertEquals(SyncOutcome.Deduplicated, classifier.classify(resp))
    }

    @Test
    fun `classifies 409 without ALREADY_APPLIED as PermanentClientError`() {
        val resp = HttpSyncResponse(statusCode = 409, body = "VERSION_CONFLICT")
        assertEquals(SyncOutcome.PermanentClientError(409), classifier.classify(resp))
    }

    @Test
    fun `classifies 401 as AuthExpired`() {
        assertEquals(SyncOutcome.AuthExpired, classifier.classify(HttpSyncResponse(statusCode = 401)))
    }

    @Test
    fun `classifies 429 as RateLimited preserving retryAfterSeconds`() {
        val resp = HttpSyncResponse(statusCode = 429, retryAfterSeconds = 90L)
        assertEquals(SyncOutcome.RateLimited(90L), classifier.classify(resp))
    }

    @Test
    fun `classifies other 4xx statuses as PermanentClientError`() {
        assertEquals(SyncOutcome.PermanentClientError(400), classifier.classify(HttpSyncResponse(statusCode = 400)))
        assertEquals(SyncOutcome.PermanentClientError(403), classifier.classify(HttpSyncResponse(statusCode = 403)))
        assertEquals(SyncOutcome.PermanentClientError(404), classifier.classify(HttpSyncResponse(statusCode = 404)))
        assertEquals(SyncOutcome.PermanentClientError(422), classifier.classify(HttpSyncResponse(statusCode = 422)))
    }

    @Test
    fun `classifies timeouts and 5xx as TransientFailure`() {
        assertEquals(
            SyncOutcome.TransientFailure(statusCode = null, timedOut = true),
            classifier.classify(HttpSyncResponse(statusCode = 200, timedOut = true))
        )
        assertEquals(
            SyncOutcome.TransientFailure(statusCode = 500, timedOut = false),
            classifier.classify(HttpSyncResponse(statusCode = 500))
        )
        assertEquals(
            SyncOutcome.TransientFailure(statusCode = 503, timedOut = false),
            classifier.classify(HttpSyncResponse(statusCode = 503))
        )
    }
}
