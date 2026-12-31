package dev.luminyra.pier

import io.ktor.client.HttpClient
import io.ktor.http.Url
import io.ktor.http.isSecure
import kotlin.concurrent.Volatile
import kotlin.time.Clock
import kotlinx.atomicfu.atomic
import kotlinx.atomicfu.locks.reentrantLock
import kotlinx.atomicfu.locks.withLock
import kotlinx.coroutines.*

/** Prefixes of credentials that never belong in an app, such as ward_sk_ or enroll_. */
private val serviceKey = Regex("^(?:(?:[a-z0-9][a-z0-9-]*_)?(?:sk|rk|mk|mo|enroll)_|-----BEGIN)", RegexOption.IGNORE_CASE)

internal fun now() = Clock.System.now().toEpochMilliseconds()

/** Ktor itself completes or repairs what is not an address. */
private fun checkAddress(value: String) {
    val valid = Regex("^wss?://[^/?#]").containsMatchIn(value) && value.none { it <= ' ' || it == '\\' || it == '#' }
    val url = if (valid) runCatching { Url(value) }.getOrNull() else null
    require(url != null && url.user == null && url.password == null && url.host.isNotEmpty() &&
        (url.protocol.isSecure() || url.host.lowercase() in setOf("localhost", "127.0.0.1", "[::1]"))) { "Invalid Pier URL" }
}

private suspend fun credentials(source: suspend () -> String?): ByteArray {
    val token = source()?.takeIf { it.isNotEmpty() }
        ?: throw PierError("UNAUTHENTICATED", "User token required")
    require(token.none { it.isWhitespace() } && !serviceKey.containsMatchIn(token)) {
        "Expected a user access token"
    }
    return token.encodeToByteArray()
}

/** One connection. The application decides whether to reconnect or ask for sign-in. */
class PierClient private constructor(
    private val accessToken: suspend () -> String?,
    private val timeoutMs: Long,
    private val onPush: (PierFrame) -> Unit,
    private val onClose: (PierClosed) -> Unit,
) : AutoCloseable {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    private val ready = CompletableDeferred<PierWelcome>()
    private val sequence = atomic(1)
    private val lock = reentrantLock()
    private val pending = mutableMapOf<Int, CompletableDeferred<ByteArray>>()
    private val closed = atomic<PierClosed?>(null)
    @Volatile private var heartbeat: Heartbeat? = null
    @Volatile private var socket: PierSocket? = null
    lateinit var welcome: PierWelcome
        private set

    companion object {
        suspend fun connect(
            url: String,
            accessToken: suspend () -> String?,
            timeoutMs: Long = 15_000,
            onPush: (PierFrame) -> Unit = {},
            onClose: (PierClosed) -> Unit = {},
            httpClient: HttpClient = defaultHttpClient(),
        ): PierClient = open(url, accessToken, timeoutMs, onPush, onClose, httpClient.socketFactory())

        internal suspend fun open(
            url: String,
            accessToken: suspend () -> String?,
            timeoutMs: Long,
            onPush: (PierFrame) -> Unit,
            onClose: (PierClosed) -> Unit,
            factory: PierSocket.Factory,
        ): PierClient {
            require(timeoutMs > 0)
            checkAddress(url)
            val token = credentials(accessToken)
            val client = PierClient(accessToken, timeoutMs, onPush, onClose)
            try {
                client.socket = factory.connect(url, client.listener(token))
                client.await(client.ready)
                client.startHeartbeat()
                return client
            } catch (cause: Throwable) {
                client.finish(PierClosed(9, "Unable to authenticate"))
                client.socket?.cancel()
                throw cause
            }
        }
    }

    private fun listener(token: ByteArray) = object : PierSocket.Listener {
        override fun opened(socket: PierSocket) {
            this@PierClient.socket = socket
            try {
                send(PierFrame(PierKind.AUTH, id = 1, payload = token))
            } catch (_: PierClosed) {
                socket.cancel()
            } finally {
                token.fill(0)
            }
        }

        override fun received(frame: ByteArray) {
            try {
                receive(PierFrame.decode(frame))
            } catch (_: Exception) {
                finish(PierClosed(9, "Invalid Pier frame"))
            }
        }

        override fun receivedText() = finish(PierClosed(9, "Binary frame required"))
        override fun lost() = this@PierClient.lost()
    }

    private fun receive(frame: PierFrame) {
        if (closed.value != null) return
        heartbeat?.received(now())
        when {
            frame.kind == PierKind.CLOSE -> finish(PierClosed.decode(frame.payload))
            !ready.isCompleted -> {
                require(frame.kind == PierKind.AUTH_OK)
                if (frame.flags and 1 != 0) {
                    ready.completeExceptionally(PierError.decode(frame.payload))
                    finish(PierClosed(1, "Authentication failed"))
                    return
                }
                welcome = PierWelcome.decode(frame.payload)
                ready.complete(welcome)
            }
            frame.kind == PierKind.RESPONSE -> {
                val reply = lock.withLock { pending[frame.id] } ?: return
                if (frame.flags and 1 != 0) reply.completeExceptionally(PierError.decode(frame.payload))
                else reply.complete(frame.payload)
            }
            frame.kind == PierKind.PUSH -> onPush(frame)
            frame.kind == PierKind.PING -> send(PierFrame(PierKind.PONG, id = frame.id))
        }
    }

    private fun startHeartbeat() {
        if (welcome.idleMs == 0L) return
        val heartbeat = Heartbeat(welcome.idleMs, timeoutMs, now())
        this.heartbeat = heartbeat
        scope.launch {
            while (isActive) {
                when (val action = heartbeat.check(now())) {
                    is Heartbeat.Action.Wait -> delay(action.ms)
                    Heartbeat.Action.Lost -> return@launch lost()
                    Heartbeat.Action.Ping -> {
                        try {
                            send(PierFrame(PierKind.PING, id = nextId()))
                        } catch (_: PierClosed) {
                            return@launch
                        }
                        delay(heartbeat.quiet)
                    }
                }
            }
        }
    }

    private fun nextId(): Int {
        while (true) {
            val id = sequence.incrementAndGet()
            if (id != 0 && lock.withLock { id !in pending }) return id
        }
    }

    private fun send(frame: PierFrame) {
        closed.value?.let { throw it }
        if (socket?.send(frame.encode()) != true) {
            lost()
            throw checkNotNull(closed.value)
        }
        heartbeat?.sent(now())
    }

    private suspend fun <T : Any> await(reply: Deferred<T>): T =
        withTimeoutOrNull(timeoutMs) { reply.await() }
            ?: throw PierError("DEADLINE_EXCEEDED", "Request timed out")

    private suspend fun exchange(kind: Int, command: Int, payload: ByteArray): ByteArray {
        val id = nextId()
        val reply = CompletableDeferred<ByteArray>()
        lock.withLock { pending[id] = reply }
        try {
            send(PierFrame(kind, command = command, id = id, payload = payload))
            return await(reply)
        } finally {
            lock.withLock { pending.remove(id) }
        }
    }

    suspend fun request(command: Int, payload: ByteArray): ByteArray =
        exchange(PierKind.REQUEST, command, payload)

    fun notify(command: Int, payload: ByteArray) =
        send(PierFrame(PierKind.REQUEST, command = command, payload = payload))

    suspend fun setBackground(background: Boolean) {
        request(1, byteArrayOf(if (background) 1 else 0))
    }

    /** Expiry in Unix milliseconds. A null result means no expiry. */
    suspend fun refresh(source: suspend () -> String? = accessToken): Long? {
        val response = exchange(PierKind.REFRESH, 0, credentials(source))
        require(response.size >= 8) { "Invalid Pier expiry" }
        return response.number(0, 8).takeUnless { it == 0L }
    }

    private fun lost() = finish(PierClosed(-1, "Connection lost"))

    private fun finish(error: PierClosed, local: Boolean = false) {
        if (!closed.compareAndSet(null, error)) return
        scope.cancel()
        ready.completeExceptionally(error)
        lock.withLock { pending.values.toList() }.forEach { it.completeExceptionally(error) }
        if (local) {
            socket?.send(PierFrame(PierKind.CLOSE, payload = ByteArray(2)).encode())
        }
        socket?.close()
        try {
            onClose(error)
        } catch (_: Exception) {
            // A listener failure must not mask the original close reason.
        }
    }

    override fun close() = finish(PierClosed(0, "Closed"), local = true)
}
