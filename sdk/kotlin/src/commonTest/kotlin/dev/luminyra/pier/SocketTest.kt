package dev.luminyra.pier

import io.ktor.client.HttpClient
import io.ktor.client.plugins.cookies.HttpCookies
import io.ktor.http.HttpHeaders
import io.ktor.server.application.install
import io.ktor.server.cio.CIO
import io.ktor.server.engine.embeddedServer
import io.ktor.server.response.respondRedirect
import io.ktor.server.routing.get
import io.ktor.server.routing.routing
import io.ktor.server.websocket.DefaultWebSocketServerSession
import io.ktor.server.websocket.WebSockets
import io.ktor.server.websocket.webSocket
import io.ktor.websocket.CloseReason
import io.ktor.websocket.Frame
import io.ktor.websocket.close
import kotlin.test.*
import kotlinx.coroutines.*
import kotlinx.coroutines.channels.Channel

/** The platform's own WebSocket against a server on this machine. */
class SocketTest {
    private class Server(val port: Int) {
        val received = Channel<PierFrame>(Channel.UNLIMITED)
        val headers = mutableListOf<String?>()
        val closed = CompletableDeferred<CloseReason?>()
        var redirected = 0
    }

    private fun serve(handle: suspend DefaultWebSocketServerSession.(PierFrame) -> Unit, test: suspend CoroutineScope.(Server) -> Unit) = runBlocking {
        lateinit var state: Server
        val server = embeddedServer(CIO, port = 0, host = "127.0.0.1") {
            install(WebSockets)
            routing {
                webSocket("/ws") {
                    state.headers += call.request.headers[HttpHeaders.Cookie]
                    for (message in incoming) {
                        val frame = PierFrame.decode((message as Frame.Binary).data)
                        state.received.send(frame)
                        if (frame.kind == PierKind.AUTH) answer(PierFrame(PierKind.AUTH_OK, id = 1, payload = ByteArray(14)))
                        else handle(frame)
                    }
                    state.closed.complete(closeReason.await())
                }
                get("/moved") { state.redirected++; call.respondRedirect("/ws") }
            }
        }.startSuspend(wait = false)
        try {
            state = Server(server.engine.resolvedConnectors().first().port)
            withTimeout(20_000) { test(state) }
        } finally {
            server.stopSuspend(0, 0)
        }
    }

    @Test fun exchangesFramesAndClosesInOrder() = serve({ frame ->
        if (frame.kind == PierKind.REQUEST && frame.id != 0) answer(PierFrame(PierKind.RESPONSE, id = frame.id, payload = frame.payload))
    }) { server ->
        val client = PierClient.connect("ws://127.0.0.1:${server.port}/ws", { "user" })
        assertEquals("user", server.received.receive().payload.decodeToString())
        // Larger than the 1 MiB that Apple accepts by default.
        val large = ByteArray(3 shl 20) { it.toByte() }
        assertContentEquals(large, client.request(7, large))
        server.received.receive()
        repeat(50) { client.notify(it, byteArrayOf()) }
        client.close()
        assertEquals((0 until 50).toList(), List(50) { server.received.receive().command })
        assertEquals(PierKind.CLOSE, server.received.receive().kind)
        assertEquals(1000, server.closed.await()?.code?.toInt())
        assertNull(server.headers.single())
    }

    @Test fun lossIsReconnectable() = serve({ close(CloseReason(CloseReason.Codes.GOING_AWAY, "")) }) { server ->
        val closed = CompletableDeferred<PierClosed>()
        val client = PierClient.connect("ws://127.0.0.1:${server.port}/ws", { "user" }, onClose = { closed.complete(it) })
        assertTrue(assertFailsWith<PierClosed> { client.request(1, byteArrayOf()) }.shouldReconnect)
        assertEquals(-1, closed.await().reason)
    }

    @Test fun refusedHandshakesDoNotFollowRedirects() = serve({}) { server ->
        for (path in listOf("moved", "missing")) {
            assertEquals(-1, assertFailsWith<PierClosed> {
                PierClient.connect("ws://127.0.0.1:${server.port}/$path", { "user" })
            }.reason)
        }
        assertEquals(1, server.redirected)
        assertTrue(server.received.tryReceive().isFailure)
    }

    @Test fun cancellationEndsTheConnection() = serve({}) { server ->
        val connected = CompletableDeferred<PierClient>()
        val session = PierSession("ws://127.0.0.1:${server.port}/ws", { "user" })
        val job = launch { session.run { connected.complete(it) } }
        connected.await()
        job.cancelAndJoin()
        assertNotNull(server.closed.await())
        assertFailsWith<PierClosed> { connected.await().notify(1, byteArrayOf()) }
    }

    @Test fun refusesAClientThatKeepsCookies() = runBlocking {
        val http = HttpClient(platformHttpClient().engine) { install(HttpCookies) }
        assertFailsWith<IllegalArgumentException> { PierClient.connect("wss://pier.test/ws", { "user" }, httpClient = http) }
        http.close()
    }
}

private suspend fun DefaultWebSocketServerSession.answer(frame: PierFrame) = send(Frame.Binary(true, frame.encode()))
