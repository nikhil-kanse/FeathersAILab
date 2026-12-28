package com.feathersailab.sync

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test

class PayloadNormalizerTest {

    private val normalizer = PayloadNormalizer()

    @Test
    fun `validateEntityId rejects empty and whitespace-only values`() {
        assertThrows(IllegalArgumentException::class.java) {
            normalizer.validateEntityId("")
        }
        assertThrows(IllegalArgumentException::class.java) {
            normalizer.validateEntityId("   \t\n  ")
        }
    }

    @Test
    fun `validateEntityId accepts non-blank ids`() {
        normalizer.validateEntityId("entity-1")
    }

    @Test
    fun `normalize preserves null, blank, and non-blank payloads for DELETE`() {
        assertNull(normalizer.normalize(MutationOp.DELETE, null))
        assertEquals("", normalizer.normalize(MutationOp.DELETE, ""))
        assertEquals("   ", normalizer.normalize(MutationOp.DELETE, "   "))
        assertEquals("""{"reason":"user"}""", normalizer.normalize(MutationOp.DELETE, """{"reason":"user"}"""))
    }

    @Test
    fun `normalize rejects null payload for CREATE and UPDATE`() {
        val createEx = assertThrows(IllegalArgumentException::class.java) {
            normalizer.normalize(MutationOp.CREATE, null)
        }
        assertEquals("payload required for CREATE", createEx.message)

        val updateEx = assertThrows(IllegalArgumentException::class.java) {
            normalizer.normalize(MutationOp.UPDATE, null)
        }
        assertEquals("payload required for UPDATE", updateEx.message)
    }

    @Test
    fun `normalize coerces blank payloads to empty JSON object for CREATE and UPDATE`() {
        assertEquals("{}", normalizer.normalize(MutationOp.CREATE, ""))
        assertEquals("{}", normalizer.normalize(MutationOp.CREATE, "  \t  "))
        assertEquals("{}", normalizer.normalize(MutationOp.UPDATE, ""))
        assertEquals("{}", normalizer.normalize(MutationOp.UPDATE, "\n"))
    }

    @Test
    fun `normalize preserves non-blank payloads for CREATE and UPDATE`() {
        assertEquals("""{"name":"a"}""", normalizer.normalize(MutationOp.CREATE, """{"name":"a"}"""))
        assertEquals("""{"name":"b"}""", normalizer.normalize(MutationOp.UPDATE, """{"name":"b"}"""))
    }
}
