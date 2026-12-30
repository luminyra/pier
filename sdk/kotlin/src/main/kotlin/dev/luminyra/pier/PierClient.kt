package dev.luminyra.pier

import java.io.Closeable
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import java.nio.ByteBuffer
import kotlinx.coroutines.*
import okhttp3.*
import okio.ByteString
import okio.ByteString.Companion.toByteString

/** Prefixes of credentials that never belong in an app, such as ward_sk_ or enroll_. */
private val serviceKey = Regex("^(?:(?:[a-z0-9][a-z0-9-]*_)?(?:sk|rk|mk|mo|enroll)_|-----BEGIN)", RegexOption.IGNORE_CASE)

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
) : Closeable {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    private val ready = CompletableDeferred<PierWelcome>()
    private val sequence = AtomicInteger(1)
    private val pending = ConcurrentHashMap<Int, CompletableDeferred<ByteArray>>()
    private val closed = AtomicReference<PierClosed?>(null)
    @Volatile private var heartbeat: Heartbeat? = null
    @Volatile private var socket: WebSocket? = null
    lateinit var welcome: PierWelcome
        private set

    companion object {
        suspend fun connect(
            url: String,
            accessToken: suspend () -> String?,
            timeoutMs: Long = 15_000,
            onPush: (PierFrame) -> Unit = {},
            onClose: (PierClosed) -> Unit = {},
            httpClient: OkHttpClient = OkHttpClient(),
        ): PierClient {
            val factory = httpClient.newBuilder()
                .cookieJar(CookieJar.NO_COOKIES).authenticator(Authenticator.NONE)
                .followRedirects(false).followSslRedirects(false).retryOnConnectionFailure(false)
                .build()
            return open(url, accessToken, timeoutMs, onPush, onClose, factory)
        }

        internal suspend fun open(
            url: String,
            accessToken: suspend () -> String?,
            timeoutMs: Long,
            onPush: (PierFrame) -> Unit,
            onClose: (PierClosed) -> Unit,
            factory: WebSocket.Factory,
        ): PierClient {
            require(timeoutMs > 0 && (url.startsWith("wss://") || url.startsWith("ws://")))
            val request = Request.Builder().url(url).build()
            with(request.url) {
                require(username.isEmpty() && password.isEmpty() && fragment == null &&
                    (isHttps || host in setOf("localhost", "127.0.0.1", "::1"))) { "Invalid Pier URL" }
            }
            val token = credentials(accessToken)
            val client = PierClient(accessToken, timeoutMs, onPush, onClose)
            try {
                client.socket = factory.newWebSocket(request, client.listener(token))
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

    private fun listener(token: ByteArray) = object : WebSocketListener() {
        override fun onOpen(webSocket: WebSocket, response: Response) {
            socket = webSocket
            try {
                send(PierFrame(PierKind.AUTH, id = 1, payload = token))
            } catch (_: PierClosed) {
                webSocket.cancel()
            } finally {
                token.fill(0)
            }
        }

        override fun onMessage(webSocket: WebSocket, bytes: ByteString) {
            try {
                receive(PierFrame.decode(bytes.toByteArray()))
            } catch (_: Exception) {
                finish(PierClosed(9, "Invalid Pier frame"))
            }
        }

        override fun onMessage(webSocket: WebSocket, text: String) = finish(PierClosed(9, "Binary frame required"))
        override fun onClosing(webSocket: WebSocket, code: Int, reason: String) = lost()
        override fun onClosed(webSocket: WebSocket, code: Int, reason: String) = lost()
        override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) = lost()
    }

    private fun receive(frame: PierFrame) {
        if (closed.get() != null) return
        heartbeat?.received(System.currentTimeMillis())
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
                val reply = pending[frame.id] ?: return
                if (frame.flags and 1 != 0) reply.completeExceptionally(PierError.decode(frame.payload))
                else reply.complete(frame.payload)
            }
            frame.kind == PierKind.PUSH -> onPush(frame)
            frame.kind == PierKind.PING -> send(PierFrame(PierKind.PONG, id = frame.id))
        }
    }

    private fun startHeartbeat() {
        if (welcome.idleMs == 0L) return
        val heartbeat = Heartbeat(welcome.idleMs, timeoutMs, System.currentTimeMillis())
        this.heartbeat = heartbeat
        scope.launch {
            while (isActive) {
                when (val action = heartbeat.check(System.currentTimeMillis())) {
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
            if (id != 0 && !pending.containsKey(id)) return id
        }
    }

    private fun send(frame: PierFrame) {
        closed.get()?.let { throw it }
        if (socket?.send(frame.encode().toByteString()) != true) {
            lost()
            throw checkNotNull(closed.get())
        }
        heartbeat?.sent(System.currentTimeMillis())
    }

    private suspend fun <T : Any> await(reply: Deferred<T>): T =
        withTimeoutOrNull(timeoutMs) { reply.await() }
            ?: throw PierError("DEADLINE_EXCEEDED", "Request timed out")

    private suspend fun exchange(kind: Int, command: Int, payload: ByteArray): ByteArray {
        val id = nextId()
        val reply = CompletableDeferred<ByteArray>()
        pending[id] = reply
        try {
            send(PierFrame(kind, command = command, id = id, payload = payload))
            return await(reply)
        } finally {
            pending.remove(id)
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
        return ByteBuffer.wrap(response).long.takeUnless { it == 0L }
    }

    private fun lost() = finish(PierClosed(-1, "Connection lost"))

    private fun finish(error: PierClosed, local: Boolean = false) {
        if (!closed.compareAndSet(null, error)) return
        scope.cancel()
        ready.completeExceptionally(error)
        pending.values.forEach { it.completeExceptionally(error) }
        if (local) {
            socket?.send(PierFrame(PierKind.CLOSE, payload = ByteArray(2)).encode().toByteString())
        }
        socket?.close(1000, null)
        try {
            onClose(error)
        } catch (_: Exception) {
            // A listener failure must not mask the original close reason.
        }
    }

    override fun close() = finish(PierClosed(0, "Closed"), local = true)
}
