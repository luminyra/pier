package dev.luminyra.pier

import java.io.IOException
import java.nio.ByteBuffer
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
        return ByteBuffer.allocate(16 + payload.size)
            .put(1).put(kind.toByte()).putShort(flags.toShort())
            .putInt(command).putInt(id).putInt(payload.size).put(payload).array()
    }

    companion object {
        fun decode(bytes: ByteArray): PierFrame {
            val data = ByteBuffer.wrap(bytes)
            require(bytes.size >= 16 && data.get().toInt() == 1 && data.getInt(12) == bytes.size - 16) {
                "Invalid Pier frame"
            }
            return PierFrame(data.get().toInt() and 255, data.short.toInt() and 65535,
                data.int, data.int, bytes.copyOfRange(16, bytes.size))
        }
    }
}

class PierWelcome(val idleMs: Long, val timeMs: Long, val session: String) {
    companion object {
        fun decode(bytes: ByteArray): PierWelcome {
            require(bytes.size >= 14)
            val data = ByteBuffer.wrap(bytes)
            val idle = data.int.toLong() and 0xffff_ffffL
            val time = data.long
            val length = data.short.toInt() and 65535
            require(length <= data.remaining())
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
            return PierClosed(ByteBuffer.wrap(bytes).short.toInt() and 65535, bytes.decodeToString(2))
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
