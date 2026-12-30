import Foundation
import Testing
@testable import LuminyraPier

private let endpoint = URL(string: "wss://gateway.test/ws")!
private let welcome = Data([0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 1, 65])

@Test func protocolVectors() throws {
    let bytes = Data([1, 5, 0, 3, 1, 2, 3, 4, 5, 6, 7, 8, 0, 0, 0, 2, 9, 10])
    let frame = PierFrame(kind: .request, flags: 3, command: 0x01020304, id: 0x05060708, payload: Data([9, 10]))
    #expect(try frame.encoded() == bytes)
    #expect(try PierFrame(decoding: bytes) == frame)
    #expect(throws: PierClosed.self) { try PierFrame(decoding: bytes.dropLast()) }
    #expect(throws: PierClosed.self) { try PierWelcome(decoding: welcome.dropLast()) }
    #expect(try PierWelcome(decoding: welcome).timeMs == 1)
    #expect(PierClosed(decoding: Data([1, 244])).needsSignIn)
    #expect(PierClosed(decoding: Data([0, 7])).shouldReconnect)
}

@Test func rejectsSecretsAndInsecureTransport() async throws {
    for token in ["", "ward_sk_test", "till_sk_test", "parley_sk_test", "berth_enroll_x", "my-app_enroll_x", "sk_test", "Bearer x", "\n"] {
        await #expect(throws: PierError.self) {
            _ = try await PierClient.connect(url: endpoint, accessToken: { token }, socket: { _ in
                Issue.record("Unexpected socket")
                throw CancellationError()
            })
        }
    }
    await #expect(throws: PierError.self) {
        _ = try await PierClient.connect(url: URL(string: "ws://example.test")!, accessToken: { "user" })
    }
}

private final class FakeSocket: PierSocket {
    let messages = AsyncStream<Data>.makeStream()
    let idleMs: UInt8
    let answersPing: Bool

    init(idleMs: UInt8 = 0, answersPing: Bool = true) {
        self.idleMs = idleMs
        self.answersPing = answersPing
    }

    func send(_ bytes: Data) async throws {
        let frame = try PierFrame(decoding: bytes)
        let reply: PierFrame
        switch frame.kind {
        case .auth:
            #expect(frame.payload == Data("user".utf8))
            reply = .init(kind: .authOK, payload: Data([0, 0, 0, idleMs]) + welcome.dropFirst(4))
        case .ping where answersPing: reply = .init(kind: .pong, id: frame.id)
        case .refresh:
            #expect(frame.payload == Data("fresh".utf8))
            reply = .init(kind: .response, id: frame.id, payload: Data([0, 0, 0, 0, 0, 0, 0, 42]))
        case .request where frame.command == 100: return
        case .request where frame.command == 101:
            reply = .init(kind: .response, flags: 1, id: frame.id, payload: Data(#"{"code":"NOT_FOUND"}"#.utf8))
        case .request where frame.command == 102:
            reply = .init(kind: .close, payload: Data([1, 244]))
        case .request where frame.command == 105:
            reply = .init(kind: .close, payload: Data([0, 7]))
        case .request where frame.command == 103:
            #expect(frame.id == 0)
            return
        case .request where frame.command == 104:
            messages.continuation.yield(try PierFrame(kind: .push, command: 7, payload: Data([8])).encoded())
            reply = .init(kind: .response, id: frame.id)
        case .close:
            messages.continuation.finish()
            await Task.yield()
            return
        case .request:
            reply = .init(kind: .response, id: frame.id, payload: frame.payload)
        default: return
        }
        messages.continuation.yield(try reply.encoded())
    }

    func receive() async throws -> Data {
        for await item in messages.stream { return item }
        throw CancellationError()
    }

    func close() { messages.continuation.finish() }
}

@Test func session() async throws {
    let socket = FakeSocket()
    let client = try await PierClient.connect(url: endpoint, accessToken: { "user" }, timeout: .seconds(1),
                                              socket: { _ in socket })
    #expect(client.welcome.session == "A")
    async let a = client.request(command: 2, payload: Data([42]))
    async let b = client.request(command: 3, payload: Data([43]))
    let result = try await [a, b]
    #expect(result == [Data([42]), Data([43])])
    try await client.notify(command: 103)
    try await client.setBackground(true)
    #expect(try await client.refresh(accessToken: { "fresh" }) == 42)
    do {
        _ = try await client.request(command: 101)
        Issue.record("Missing RPC error")
    } catch let error as PierError { #expect(error.code == "NOT_FOUND") }
    await #expect(throws: PierClosed.self) { try await client.request(command: 102) }
    await #expect(throws: PierClosed.self) { try await client.request(command: 2) }
    await client.close()
}

@Test func deadlineAndCancellation() async throws {
    let client = try await PierClient.connect(url: endpoint, accessToken: { "user" }, timeout: .milliseconds(100),
                                              socket: { _ in FakeSocket() })
    let task = Task { try await client.request(command: 100) }
    task.cancel()
    await #expect(throws: CancellationError.self) { try await task.value }
    do {
        _ = try await client.request(command: 100)
        Issue.record("Expected timeout")
    } catch let error as PierError { #expect(error.code == "DEADLINE_EXCEEDED") }
    await client.close()
}

@Test func pushThenLocalClose() async throws {
    let events = AsyncStream<Int>.makeStream()
    let client = try await PierClient.connect(url: endpoint, accessToken: { "user" }, socket: { _ in FakeSocket() },
                                              onPush: { frame in
        #expect(frame.payload == Data([8]))
        events.continuation.yield(Int(frame.command))
    }, onClose: { event in
        events.continuation.yield(event.reason)
    })
    _ = try await client.request(command: 104)
    await client.close()
    await client.close()
    events.continuation.finish()
    var received: [Int] = []
    for await event in events.stream { received.append(event) }
    #expect(received == [7, 0])
}

@Test(.timeLimit(.minutes(1))) func connectionRestartsRenewsAndStops() async throws {
    let (events, sink) = AsyncStream<PierConnection.Event>.makeStream()
    let connection = try PierConnection(
        url: endpoint, accessToken: { "user" }, renew: { "fresh" },
        refreshInterval: .milliseconds(50), initialBackoff: .milliseconds(5),
        socket: { _ in FakeSocket() }, onEvent: { sink.yield($0) })
    await connection.start()
    await connection.start()
    var iterator = events.makeAsyncIterator()
    guard case .connected = await iterator.next() else { Issue.record("Expected connection"); return }
    guard case .refreshed(let expiry) = await iterator.next() else { Issue.record("Expected renewal"); return }
    #expect(expiry == 42)
    _ = try await connection.request(command: 104)
    guard case .push(let frame) = await iterator.next() else { Issue.record("Expected push"); return }
    #expect(frame.command == 7)
    await #expect(throws: PierClosed.self) { try await connection.request(command: 105) }
    guard case .retry(let attempt, let delay, _) = await iterator.next() else { Issue.record("Expected retry"); return }
    #expect(attempt == 1)
    #expect(delay <= .milliseconds(5))
    guard case .connected = await iterator.next() else { Issue.record("Expected reconnect"); return }
    await #expect(throws: PierClosed.self) { try await connection.request(command: 102) }
    guard case .stopped(let error) = await iterator.next() else { Issue.record("Expected terminal close"); return }
    #expect((error as? PierClosed)?.needsSignIn == true)
    await connection.close()
    await #expect(throws: PierError.self) { try await connection.request(command: 104) }
}

@Test(.timeLimit(.minutes(1))) func closeCancelsBackoff() async throws {
    let (events, sink) = AsyncStream<PierConnection.Event>.makeStream()
    let connection = try PierConnection(url: endpoint, accessToken: { "user" }, socket: { _ in
        throw URLError(.cannotConnectToHost)
    }, onEvent: { sink.yield($0) })
    await connection.start()
    var iterator = events.makeAsyncIterator()
    guard case .retry = await iterator.next() else { Issue.record("Expected backoff"); return }
    await connection.close()
    guard case .stopped(nil) = await iterator.next() else { Issue.record("Expected local stop"); return }
}

@Test(.timeLimit(.minutes(1))) func silentTransportClosesWithAReconnectableReason() async throws {
    let (events, sink) = AsyncStream<PierClosed>.makeStream()
    let client = try await PierClient.connect(
        url: endpoint, accessToken: { "user" }, timeout: .milliseconds(40),
        socket: { _ in FakeSocket(idleMs: 90, answersPing: false) }, onClose: { sink.yield($0) })
    let chatter = Task {
        while !Task.isCancelled {
            try await client.notify(command: 103)
            try await Task.sleep(for: .milliseconds(5))
        }
    }
    defer { chatter.cancel() }
    var iterator = events.makeAsyncIterator()
    let closed = try #require(await iterator.next())
    #expect(closed.reason == -1)
    #expect(closed.shouldReconnect)
}

@Test func answeredPingsKeepAQuietConnection() async throws {
    let client = try await PierClient.connect(
        url: endpoint, accessToken: { "user" }, timeout: .milliseconds(200),
        socket: { _ in FakeSocket(idleMs: 90) }, onClose: { #expect($0.reason == 0) })
    try await Task.sleep(for: .milliseconds(600))
    #expect(try await client.request(command: 2, payload: Data([1])) == Data([1]))
    await client.close()
}

// TypeScript and Kotlin test the same table: 90 s idle timeout, 15 s request timeout.
@Test func heartbeatRules() {
    let zero = ContinuousClock.now
    func at(_ seconds: Int) -> ContinuousClock.Instant { zero.advanced(by: .seconds(seconds)) }
    func start() -> Heartbeat { Heartbeat(idle: .seconds(90), timeout: .seconds(15), now: zero) }
    var beat = start()
    #expect(beat.check(at: at(0)) == .wait(.seconds(30)))
    beat.sent(at: at(29)) // Sending alone does not prove that anything arrives.
    #expect(beat.check(at: at(30)) == .ping)
    #expect(beat.check(at: at(59)) == .wait(.seconds(1)))
    #expect(beat.check(at: at(60)) == .lost)
    beat = start()
    beat.received(at: at(29)) // The server still needs a sign of life.
    #expect(beat.check(at: at(30)) == .ping)
    beat.sent(at: at(30))
    beat.received(at: at(31)) // Any frame, not only a pong.
    #expect(beat.check(at: at(45)) == .wait(.seconds(15)))
    beat = start()
    #expect(beat.check(at: at(30)) == .ping)
    #expect(beat.check(at: at(3600)) == .ping) // Slept for an hour: a fresh ping first.
    #expect(beat.check(at: at(3629)) == .wait(.seconds(1)))
    #expect(beat.check(at: at(3630)) == .lost)
    #expect(Heartbeat(idle: .seconds(90), timeout: .seconds(60), now: zero).wait == .seconds(60))
}
