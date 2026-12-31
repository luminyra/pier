package dev.luminyra.pier

import io.ktor.client.HttpClient
import kotlin.concurrent.Volatile
import kotlin.random.Random
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeSource
import kotlinx.coroutines.*
import kotlinx.coroutines.sync.Mutex

/**
 * Run in a caller-owned coroutine. Cancel that job to disconnect, including during backoff.
 * No business request is replayed on a new connection.
 */
class PierSession(
    url: String,
    accessToken: suspend () -> String?,
    private val expiresAtMs: () -> Long? = { null },
    private val renew: suspend () -> String? = accessToken,
    private val refreshAheadMs: Long = 60_000,
    private val minDelayMs: Long = 500,
    private val maxDelayMs: Long = 30_000,
    timeoutMs: Long = 15_000,
    onPush: (PierFrame) -> Unit = {},
    httpClient: HttpClient = defaultHttpClient(),
) {
    init {
        require(refreshAheadMs >= 0 && minDelayMs > 0 && maxDelayMs >= minDelayMs)
        require(maxDelayMs < Long.MAX_VALUE / 2)
    }

    internal var connect: suspend ((PierClosed) -> Unit) -> PierClient = { closed ->
        PierClient.connect(url, accessToken, timeoutMs, onPush, closed, httpClient)
    }
    private val running = Mutex()
    @Volatile var connection: PierClient? = null
        private set

    /** Returns the final close reason. Credential errors propagate without retrying them. */
    suspend fun run(
        onDisconnected: (PierClosed) -> Unit = {},
        onConnected: suspend (PierClient) -> Unit = {},
    ): PierClosed {
        check(running.tryLock()) { "Session is already running" }
        try {
            var backoff = minDelayMs
            while (true) {
                currentCoroutineContext().ensureActive()
                val closed = CompletableDeferred<PierClosed>()
                val start = TimeSource.Monotonic.markNow()
                val reason = try {
                    connect { closed.complete(it) }.use { socket ->
                        connection = socket
                        try {
                            coroutineScope {
                                val renewal = launch { renewUntilClosed(socket, closed) }
                                try {
                                    if (!closed.isCompleted) onConnected(socket)
                                    closed.await()
                                } finally {
                                    renewal.cancel()
                                }
                            }
                        } finally {
                            connection = null
                        }
                    }
                } catch (e: PierClosed) {
                    e
                } catch (e: PierError) {
                    if (e.code != "DEADLINE_EXCEEDED") throw e
                    PierClosed(-1, "Connection timed out")
                }
                onDisconnected(reason)
                if (!reason.shouldReconnect) return reason
                if (reason.reason == 2 && renew().isNullOrEmpty()) {
                    throw PierError("UNAUTHENTICATED", "User token required")
                }
                if (start.elapsedNow() >= 60.seconds) backoff = minDelayMs
                delay(Random.nextLong(maxOf(1, backoff / 2), backoff + 1))
                backoff = minOf(maxDelayMs, backoff * 2)
            }
        } finally {
            running.unlock()
        }
    }

    private suspend fun renewUntilClosed(socket: PierClient, closed: Deferred<PierClosed>) {
        var expiry = expiresAtMs() ?: return
        while (!closed.isCompleted) {
            val remaining = expiry - now()
            delay((remaining - minOf(refreshAheadMs, remaining.coerceAtLeast(0) / 2)).coerceAtLeast(1))
            if (closed.isCompleted) return
            val next = socket.refresh(renew) ?: return
            if (next <= now() || next <= expiry) {
                throw PierError("PIER_TOKEN_NOT_RENEWED", "Renewal did not extend the session")
            }
            expiry = next
        }
    }
}
