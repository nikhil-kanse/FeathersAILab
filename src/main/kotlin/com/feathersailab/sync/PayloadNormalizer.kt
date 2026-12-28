package com.feathersailab.sync

/**
 * Validates sync mutation inputs and normalizes payloads according to operation rules:
 * - `entityId` must not be blank.
 * - `DELETE` preserves `null` and blank payloads as-is.
 * - `CREATE` and `UPDATE` require a non-null payload and coerce blank strings to `"{}"`.
 */
class PayloadNormalizer {

    fun validateEntityId(entityId: String) {
        if (entityId.isBlank()) {
            throw IllegalArgumentException("entityId cannot be blank")
        }
    }

    fun normalize(op: MutationOp, payload: String?): String? = when (op) {
        MutationOp.DELETE -> payload
        MutationOp.CREATE, MutationOp.UPDATE -> {
            if (payload == null) {
                throw IllegalArgumentException("payload required for $op")
            }
            if (payload.isBlank()) EMPTY_JSON_OBJECT else payload
        }
    }

    companion object {
        const val EMPTY_JSON_OBJECT = "{}"
    }
}
