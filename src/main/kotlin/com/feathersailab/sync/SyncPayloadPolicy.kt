package com.feathersailab.sync

/**
 * Validates and normalizes incoming sync mutation inputs according to legacy caller rules:
 * - Blank entityId is checked before payload validation.
 * - DELETE permits null or blank payloads untouched.
 * - CREATE and UPDATE reject null payloads and coerce whitespace-only payloads to "{}".
 */
internal object SyncPayloadPolicy {
    fun validateEntityId(entityId: String) {
        if (entityId.isBlank()) {
            throw IllegalArgumentException("entityId cannot be blank")
        }
    }

    fun normalizePayload(op: MutationOp, payload: String?): String? {
        if (op == MutationOp.DELETE) return payload
        if (payload == null) {
            throw IllegalArgumentException("payload required for $op")
        }
        return if (payload.isBlank()) "{}" else payload
    }
}
