package dev.luminyra.pier

import kotlinx.io.IOException
import kotlinx.serialization.json.*

object PierKind {
    const val AUTH = 1
    const val AUTH_OK = 2
    const val PING = 3
    const val PONG = 4
    const val REQUEST = 5
    const val RESPONSE = 6
    const val PUSH = 7
    const val CLOSE = 8
    const val REFRESH = 9
}

/** Reads [size] bytes from [at] on, the highest first. */
internal fun ByteArray.number(at: Int, size: Int): Long =
    (at until at + size).fold(0L) { value, i -> (value shl 8) or (this[i].toLong() and 255) }

private fun ByteArray.int(at: Int) = number(at, 4).toInt()

private fun ByteArray.put(at: Int, size: Int, value: Int) {
    for (i in 0 until size) this[at + i] = (value ushr 8 * (size - 1 - i)).toByte()
}

/** Command and ID carry the full wire uint32 range using their raw Int bits. */
class PierFrame(
    val kind: Int,
    val flags: Int = 0,
    val command: Int = 0,
    val id: Int = 0,
    val payload: ByteArray = byteArrayOf(),
) {
    fun encode(): ByteArray {
        require(kind in 0..255 && flags in 0..65535)
        val bytes = ByteArray(16 + payload.size)
        bytes[0] = 1
        bytes[1] = kind.toByte()
        bytes.put(2, 2, flags)
        bytes.put(4, 4, command)
        bytes.put(8, 4, id)
        bytes.put(12, 4, payload.size)
        payload.copyInto(bytes, 16)
        return bytes
    }

    companion object {
        fun decode(bytes: ByteArray): PierFrame {
            require(bytes.size >= 16 && bytes[0].toInt() == 1 && bytes.int(12) == bytes.size - 16) {
                "Invalid Pier frame"
            }
            return PierFrame(bytes.number(1, 1).toInt(), bytes.number(2, 2).toInt(),
                bytes.int(4), bytes.int(8), bytes.copyOfRange(16, bytes.size))
        }
    }
}

class PierWelcome(val idleMs: Long, val timeMs: Long, val session: String) {
    companion object {
        fun decode(bytes: ByteArray): PierWelcome {
            require(bytes.size >= 14)
            val idle = bytes.number(0, 4)
            val time = bytes.number(4, 8)
            val length = bytes.number(12, 2).toInt()
            require(length <= bytes.size - 14)
            return PierWelcome(idle, time, bytes.decodeToString(14, 14 + length, throwOnInvalidSequence = true))
        }
    }
}

class PierClosed(val reason: Int, message: String) : IOException(message) {
    val shouldReconnect get() = reason in 100..499 || reason in setOf(-1, 2, 6, 7, 8)
    val needsSignIn get() = reason in setOf(1, 500, 501, 502)

    companion object {
        fun decode(bytes: ByteArray): PierClosed {
            if (bytes.size < 2) return PierClosed(0, "")
            return PierClosed(bytes.number(0, 2).toInt(), bytes.decodeToString(2))
        }
    }
}

class PierError(val code: String, message: String) : IOException(message) {
    companion object {
        internal fun decode(bytes: ByteArray): PierError = runCatching {
            val issue = Json.parseToJsonElement(bytes.decodeToString()).jsonObject
            val code = issue.getValue("code").jsonPrimitive
            require(code.isString)
            PierError(code.content, issue["message"]?.jsonPrimitive?.content.orEmpty())
        }.getOrElse { PierError("INTERNAL", "Pier request failed") }
    }
}
