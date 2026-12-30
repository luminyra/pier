package dev.luminyra.pier

import java.nio.ByteBuffer
import kotlin.test.*
import kotlinx.coroutines.*
import okhttp3.*
import okio.ByteString
import okio.ByteString.Companion.toByteString

class ClientTest {
    private class Socket : WebSocket, WebSocket.Factory {
        val frames = mutableListOf<PierFrame>()
        lateinit var listener: WebSocketListener
        lateinit var target: Request
        var shut = false
        var expiry = 321L
        var idleMs = 0
        var answersPing = true

        override fun newWebSocket(request: Request, listener: WebSocketListener): WebSocket {
            this.listener = listener
            target = request
            listener.onOpen(this, Response.Builder().request(request)
                .protocol(Protocol.HTTP_1_1).code(101).message("test").build())
            return this
        }

        override fun request() = target
        override fun queueSize() = 0L
        override fun send(text: String) = error("Binary frames only")

        override fun send(bytes: ByteString): Boolean {
            val frame = PierFrame.decode(bytes.toByteArray())
            frames += frame
            if (frame.kind == PierKind.AUTH) {
                receive(PierFrame(PierKind.AUTH_OK, id = 1, payload = ByteBuffer.allocate(15)
                    .putInt(idleMs).putLong(123).putShort(1).put(65).array()))
            }
            if (frame.kind == PierKind.PING && answersPing) receive(PierFrame(PierKind.PONG, id = frame.id))
            if (frame.kind == PierKind.REFRESH) {
                receive(PierFrame(PierKind.RESPONSE, id = frame.id, payload = ByteBuffer.allocate(8).putLong(expiry).array()))
            }
            return true
        }

        override fun close(code: Int, reason: String?): Boolean {
            shut = true
            return true
        }

        override fun cancel() { shut = true }
        fun receive(frame: PierFrame) = listener.onMessage(this, frame.encode().toByteString())

        suspend fun open(
            token: String = "user",
            onPush: (PierFrame) -> Unit = {},
            onClose: (PierClosed) -> Unit = {},
            timeoutMs: Long = 2000,
        ) = PierClient.open("wss://pier.test/ws", { token }, timeoutMs, onPush, onClose, this)
    }

    @Test fun frameWireFormat() {
        val raw = byteArrayOf(1, 7, 0, 1, 0, 0, 1, 0, 0, 0, 0, 9, 0, 0, 0, 1, 2)
        val frame = PierFrame.decode(raw)
        assertEquals(256, frame.command)
        assertEquals(9, frame.id)
        assertContentEquals(raw, frame.encode())
        assertFailsWith<IllegalArgumentException> { PierFrame.decode(raw.copyOf(16)) }
        assertFailsWith<IllegalArgumentException> { PierWelcome.decode(ByteArray(13)) }
    }

    @Test fun authPushRefreshAndClose() = runBlocking {
        val socket = Socket()
        var pushed = 0
        val client = socket.open(onPush = { pushed = it.command })
        assertEquals("A", client.welcome.session)
        assertEquals("user", socket.frames.first().payload.decodeToString())
        socket.receive(PierFrame(PierKind.PUSH, command = 12))
        assertEquals(12, pushed)
        socket.receive(PierFrame(PierKind.PING, id = 99))
        assertEquals(PierKind.PONG, socket.frames.last().kind)
        assertEquals(99, socket.frames.last().id)
        client.notify(42, byteArrayOf(2))
        assertEquals(0, socket.frames.last().id)
        assertEquals(321L, client.refresh { "new" })
        assertEquals("new", socket.frames.last().payload.decodeToString())
        client.close()
        assertTrue(socket.shut)
        assertEquals(PierKind.CLOSE, socket.frames.last().kind)
    }

    @Test fun closeListenerFailurePreservesReason() = runBlocking {
        val socket = Socket()
        var calls = 0
        val client = socket.open(onClose = {
            calls++
            error("Listener failed")
        })
        client.close()
        client.close()
        assertTrue(socket.shut)
        assertEquals(1, calls)
        val closed = assertFailsWith<PierClosed> { client.notify(42, byteArrayOf()) }
        assertEquals(0, closed.reason)
    }

    @Test fun outOfOrderRepliesAndRemoteClose() = runBlocking {
        val socket = Socket()
        val client = socket.open()
        val one = async(start = CoroutineStart.UNDISPATCHED) { client.request(45, byteArrayOf()) }
        val two = async(start = CoroutineStart.UNDISPATCHED) { client.request(46, byteArrayOf()) }
        for (frame in socket.frames.drop(1).reversed()) {
            socket.receive(PierFrame(PierKind.RESPONSE, id = frame.id, payload = byteArrayOf(frame.command.toByte())))
        }
        assertContentEquals(byteArrayOf(45), one.await())
        assertContentEquals(byteArrayOf(46), two.await())
        val failed = async(start = CoroutineStart.UNDISPATCHED) {
            assertFailsWith<PierClosed> { client.setBackground(true) }
        }
        socket.receive(PierFrame(PierKind.CLOSE, payload = byteArrayOf(1, -11)))
        assertTrue(failed.await().needsSignIn)
        assertFalse(failed.await().shouldReconnect)
        assertTrue(socket.shut)
    }

    @Test fun rejectServiceCredentials() = runBlocking {
        val socket = Socket()
        for (value in listOf("ward_sk_key", "till_sk_key", "parley_sk_key", "berth_enroll_x", "my-app_enroll_x", "mk_key", "sk_key")) {
            assertFailsWith<IllegalArgumentException> { socket.open(value) }
        }
        assertTrue(socket.frames.isEmpty())
    }

    @Test fun retriesOnlyRecoverableReasonsAndDoesNotReplay() = runBlocking {
        val sockets = mutableListOf<Socket>()
        val session = PierSession("wss://pier.test/ws", { "token" }, minDelayMs = 1, maxDelayMs = 1)
        session.connect = { closed -> Socket().also { sockets += it }.open(onClose = closed) }
        val reasons = mutableListOf<Int>()
        val result = withTimeout(2000) {
            session.run({ reasons += it.reason }) { client ->
                if (sockets.size == 1) client.notify(300, byteArrayOf())
                val reason = if (sockets.size == 1) 6 else 3
                sockets.last().receive(PierFrame(PierKind.CLOSE, payload = byteArrayOf(0, reason.toByte())))
            }
        }
        assertEquals(listOf(6, 3), reasons)
        assertEquals(3, result.reason)
        assertEquals(1, sockets.last().frames.size)
        assertTrue(sockets.all { it.shut })
        assertNull(session.connection)
    }

    @Test fun proactiveRenewalAndCancellation() = runBlocking {
        val socket = Socket()
        socket.expiry = System.currentTimeMillis() + 120_000
        val renewed = CompletableDeferred<Unit>()
        val session = PierSession("wss://pier.test/ws", { "before" }, { System.currentTimeMillis() + 5 },
            { renewed.complete(Unit); "after" })
        session.connect = { socket.open(onClose = it) }
        val job = launch { session.run() }
        withTimeout(2000) { renewed.await() }
        assertEquals("after", socket.frames.single { it.kind == PierKind.REFRESH }.payload.decodeToString())
        assertFailsWith<IllegalStateException> { session.run() }
        job.cancelAndJoin()
        assertTrue(socket.shut)
        assertNull(session.connection)
    }

    @Test fun expiredConnectionRequestsNewCredentials() = runBlocking {
        var token = "before"
        val socket = Socket()
        val session = PierSession("wss://pier.test/ws", { token }, renew = { token = "after"; token },
            minDelayMs = 1, maxDelayMs = 1)
        session.connect = { socket.open(token, onClose = it) }
        val result = withTimeout(2000) {
            session.run {
                val reason = if (token == "before") 2 else 1
                socket.receive(PierFrame(PierKind.CLOSE, payload = byteArrayOf(0, reason.toByte())))
            }
        }
        assertTrue(result.needsSignIn)
        assertEquals(listOf("before", "after"), socket.frames.map { it.payload.decodeToString() })
    }

    @Test fun silentTransportClosesWithAReconnectableReason() = runBlocking {
        val socket = Socket().apply { idleMs = 90; answersPing = false }
        val closed = CompletableDeferred<PierClosed>()
        val client = socket.open(onClose = { closed.complete(it) }, timeoutMs = 40)
        val chatter = launch(Dispatchers.Default) {
            while (!closed.isCompleted) {
                runCatching { client.notify(1, byteArrayOf()) }
                delay(5)
            }
        }
        val reason = withTimeout(5000) { closed.await() }
        chatter.cancelAndJoin()
        assertEquals(-1, reason.reason)
        assertTrue(reason.shouldReconnect)
        assertTrue(socket.shut)
    }

    @Test fun answeredPingsKeepAQuietConnection() = runBlocking {
        val socket = Socket().apply { idleMs = 90 }
        var closed: PierClosed? = null
        val client = socket.open(onClose = { closed = it }, timeoutMs = 200)
        delay(600)
        assertNull(closed)
        assertTrue(socket.frames.count { it.kind == PierKind.PING } >= 2)
        client.close()
    }

    /** TypeScript and Swift test the same table: 90 s idle timeout, 15 s request timeout. */
    @Test fun heartbeatRules() {
        fun start() = Heartbeat(90_000, 15_000, 0)
        val ping = Heartbeat.Action.Ping
        val lost = Heartbeat.Action.Lost
        fun wait(ms: Long) = Heartbeat.Action.Wait(ms)
        var beat = start()
        assertEquals(wait(30_000), beat.check(0))
        beat.sent(29_000) // Sending alone does not prove that anything arrives.
        assertEquals(ping, beat.check(30_000))
        assertEquals(wait(1000), beat.check(59_000))
        assertEquals(lost, beat.check(60_000))
        beat = start()
        beat.received(29_000) // The server still needs a sign of life.
        assertEquals(ping, beat.check(30_000))
        beat.sent(30_000)
        beat.received(31_000) // Any frame, not only a pong.
        assertEquals(wait(15_000), beat.check(45_000))
        beat = start()
        assertEquals(ping, beat.check(30_000))
        assertEquals(ping, beat.check(3_600_000)) // Slept for an hour: a fresh ping first.
        assertEquals(wait(1000), beat.check(3_629_000))
        assertEquals(lost, beat.check(3_630_000))
        assertEquals(60_000, Heartbeat(90_000, 60_000, 0).wait)
    }
}
