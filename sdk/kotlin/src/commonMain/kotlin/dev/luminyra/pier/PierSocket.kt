package dev.luminyra.pier

import io.ktor.client.HttpClient
import io.ktor.client.plugins.HttpRedirect
import io.ktor.client.plugins.cookies.HttpCookies
import io.ktor.client.plugins.pluginOrNull
import io.ktor.client.plugins.retry
import io.ktor.client.plugins.websocket.WebSockets
import io.ktor.client.plugins.websocket.webSocket
import io.ktor.util.AttributeKey
import io.ktor.websocket.CloseReason
import io.ktor.websocket.Frame
import io.ktor.websocket.close
import kotlinx.coroutines.*
import kotlinx.coroutines.channels.Channel

/** One WebSocket. No call waits for the network. */
internal interface PierSocket {
    /** Keeps the order of the calls. False once the socket is closed. */
    fun send(frame: ByteArray): Boolean
    /** Closes after what was sent before. */
    fun close()
    fun cancel()

    /** Called one at a time. [lost] comes last, also when the connection never opened. */
    interface Listener {
        fun opened(socket: PierSocket)
        fun received(frame: ByteArray)
        fun receivedText()
        fun lost()
    }

    fun interface Factory {
        fun connect(url: String, listener: Listener): PierSocket
    }
}

/** Keeps no cookies, follows no redirects and never repeats a request by itself. */
internal expect fun platformHttpClient(): HttpClient

private val shared by lazy { platformHttpClient() }

/** One for all connections that were not given one. */
internal fun defaultHttpClient(): HttpClient = shared

private val sockets = AttributeKey<HttpClient>("dev.luminyra.pier.sockets")

/** The same client for every connection of [this], and closed with it. */
private fun HttpClient.sockets(): HttpClient = attributes.computeIfAbsent(sockets) {
    config {
        followRedirects = false
        install(WebSockets)
    }.also { http ->
        coroutineContext.job.invokeOnCompletion { http.close() }
        require(http.pluginOrNull(HttpCookies) == null && http.pluginOrNull(HttpRedirect) == null) {
            "Pass an HttpClient without HttpCookies and HttpRedirect"
        }
    }
}

internal fun HttpClient.socketFactory(): PierSocket.Factory = sockets().let { http ->
    PierSocket.Factory { url, listener -> KtorSocket(http, url, listener) }
}

private class KtorSocket(http: HttpClient, url: String, listener: PierSocket.Listener) : PierSocket {
    private val queue = Channel<ByteArray>(Channel.UNLIMITED)
    private val connection = CoroutineScope(Dispatchers.Default).launch(start = CoroutineStart.LAZY) {
        try {
            http.webSocket(url, { retry { noRetry() } }) {
                listener.opened(this@KtorSocket)
                val sending = launch {
                    for (frame in queue) send(Frame.Binary(true, frame))
                    close(CloseReason(CloseReason.Codes.NORMAL, ""))
                    // Then the server closes too. Do not wait for one that is gone.
                    delay(CLOSING_MS)
                    cancel()
                }
                try {
                    for (frame in incoming) when (frame) {
                        is Frame.Binary -> listener.received(frame.data)
                        is Frame.Text -> listener.receivedText()
                        else -> {}
                    }
                } finally {
                    sending.cancel()
                }
            }
        } catch (_: Exception) {
            // Every way to lose a connection looks the same to a client.
        } finally {
            queue.cancel()
            listener.lost()
        }
    }

    init { connection.start() }

    override fun send(frame: ByteArray) = queue.trySend(frame).isSuccess
    override fun close() { queue.close() }
    override fun cancel() = connection.cancel()
}

private const val CLOSING_MS = 5_000L
