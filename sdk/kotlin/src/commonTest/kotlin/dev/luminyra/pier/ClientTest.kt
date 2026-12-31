package dev.luminyra.pier

import kotlin.test.*
import kotlinx.coroutines.*

internal fun bytes(value: Long, size: Int) = ByteArray(size) { (value ushr 8 * (size - 1 - it)).toByte() }

class ClientTest {
    /** A server that answers at once. */
    private class Socket : PierSocket, PierSocket.Factory {
        val frames = mutableListOf<PierFrame>()
        lateinit var listener: PierSocket.Listener
        var shut = false
        var expiry = 321L
        var idleMs = 0L
        var answersPing = true

        override fun connect(url: String, listener: PierSocket.Listener): PierSocket {
            this.listener = listener
            listener.opened(this)
            return this
        }

        override fun send(frame: ByteArray): Boolean {
            val sent = PierFrame.decode(frame)
            frames += sent
            if (sent.kind == PierKind.AUTH) {
                receive(PierFrame(PierKind.AUTH_OK, id = 1, payload = bytes(idleMs, 4) + bytes(123, 8) + bytes(1, 2) + 65))
            }
            if (sent.kind == PierKind.PING && answersPing) receive(PierFrame(PierKind.PONG, id = sent.id))
            if (sent.kind == PierKind.REFRESH) receive(PierFrame(PierKind.RESPONSE, id = sent.id, payload = bytes(expiry, 8)))
            return true
        }

        override fun close() { shut = true }
        override fun cancel() { shut = true }
        fun receive(frame: PierFrame) = listener.received(frame.encode())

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
        val high = PierFrame(PierKind.PUSH, flags = 65535, command = -2, id = -1).encode()
        assertEquals(listOf(65535, -2, -1), PierFrame.decode(high).run { listOf(flags, command, id) })
        assertEquals(0xffff_ffffL, PierWelcome.decode(bytes(0xffff_ffffL, 4) + ByteArray(10)).idleMs)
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

    @Test fun rejectAddressesThatCouldLeakTheToken() = runBlocking {
        val none = PierSocket.Factory { _, _ -> error("Unexpected connection") }
        for (url in listOf("ws://pier.test/ws", "ws://localhost@pier.test/", "ws://localhost\\@pier.test/", "ws://localhost.pier.test/",
            "https://pier.test/", "wss://user:password@pier.test/", "wss://pier.test/#a", "wss:// pier.test/", "wss://")) {
            assertFailsWith<IllegalArgumentException>(url) { PierClient.open(url, { "user" }, 1000, {}, {}, none) }
        }
        for (url in listOf("ws://localhost:1/ws", "ws://127.0.0.1/", "ws://[::1]:9/", "wss://pier.test/ws?client_platform=ios")) {
            assertFailsWith<IllegalStateException>(url) { PierClient.open(url, { "user" }, 1000, {}, {}, none) }
        }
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
        socket.expiry = now() + 120_000
        val renewed = CompletableDeferred<Unit>()
        val session = PierSession("wss://pier.test/ws", { "before" }, { now() + 5 },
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
                try { client.notify(1, byteArrayOf()) } catch (_: PierClosed) {}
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
