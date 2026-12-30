import Foundation

/// One authenticated connection. The application owns token rotation and reconnection.
public actor PierClient {
    public typealias AccessToken = @Sendable () async throws -> String?
    public nonisolated let welcome: PierWelcome
    private let socket: any PierSocket
    private let accessToken: AccessToken
    private let timeout: Duration
    private let onPush: @Sendable (PierFrame) -> Void
    private let onClose: @Sendable (PierClosed) -> Void
    private var reader: Task<Void, Never>?
    private var heartbeat: Task<Void, Never>?
    private var closed: PierClosed?
    private var closing: PierClosed?
    private var liveness: Heartbeat
    private var sequence: UInt32 = 1

    private struct Pending {
        let continuation: CheckedContinuation<Data, Error>
        let timer: Task<Void, Never>
    }
    private var pending: [UInt32: Pending] = [:]

    private init(socket: any PierSocket, welcome: PierWelcome, accessToken: @escaping AccessToken,
                 timeout: Duration, onPush: @escaping @Sendable (PierFrame) -> Void,
                 onClose: @escaping @Sendable (PierClosed) -> Void) {
        self.socket = socket
        self.welcome = welcome
        self.accessToken = accessToken
        self.timeout = timeout
        self.onPush = onPush
        self.onClose = onClose
        liveness = Heartbeat(idle: .milliseconds(welcome.idleMs), timeout: timeout, now: .now)
    }

    deinit {
        reader?.cancel()
        heartbeat?.cancel()
        if closed == nil { socket.close() }
    }

    private static func credentials(_ source: AccessToken) async throws -> Data {
        guard let token = try await source(), !token.isEmpty,
              !token.contains(where: \.isWhitespace), token.rangeOfCharacter(from: .controlCharacters) == nil,
              token.range(of: #"^(?:(?:[a-z0-9][a-z0-9-]*_)?(?:sk|rk|mk|mo|enroll)_|-----BEGIN)"#, options: [.regularExpression, .caseInsensitive]) == nil
        else { throw PierError(code: "UNAUTHENTICATED", message: "User token required") }
        return Data(token.utf8)
    }

    public static func connect(
        url: URL, accessToken: @escaping AccessToken, timeout: Duration = .seconds(15),
        socket: (@Sendable (URL) throws -> any PierSocket)? = nil,
        onPush: @escaping @Sendable (PierFrame) -> Void = { _ in },
        onClose: @escaping @Sendable (PierClosed) -> Void = { _ in }
    ) async throws -> PierClient {
        guard let host = url.host, !host.isEmpty, url.user == nil, url.password == nil, url.fragment == nil,
              url.query == nil, timeout > .zero,
              url.scheme == "wss" || (url.scheme == "ws" && ["localhost", "127.0.0.1", "::1", "[::1]"].contains(host))
        else { throw PierError(code: "INVALID_ARGUMENT", message: "Invalid Pier endpoint or timeout") }
        let token = try await credentials(accessToken)
        try Task.checkCancellation()
        let connection = try socket?(url) ?? WebSocket(url: url)
        do {
            let welcome = try await withThrowingTaskGroup(of: PierWelcome.self) { group in
                group.addTask {
                    try await connection.send(PierFrame(kind: .auth, id: 1, payload: token).encoded())
                    let reply = try await PierFrame(decoding: connection.receive())
                    if reply.kind == .close { throw PierClosed(decoding: reply.payload) }
                    guard reply.kind == .authOK else { throw PierClosed(reason: 9, message: "Expected AuthOK") }
                    if reply.flags & 1 != 0 { throw PierError.response(reply.payload) }
                    return try PierWelcome(decoding: reply.payload)
                }
                group.addTask {
                    try await Task.sleep(for: timeout)
                    throw PierError(code: "DEADLINE_EXCEEDED", message: "Authentication timed out")
                }
                defer { group.cancelAll() }
                do {
                    guard let value = try await group.next() else { throw CancellationError() }
                    return value
                } catch {
                    connection.close()
                    throw error
                }
            }
            let client = PierClient(socket: connection, welcome: welcome, accessToken: accessToken,
                                    timeout: timeout, onPush: onPush, onClose: onClose)
            await client.start()
            return client
        } catch {
            onClose(error as? PierClosed ?? PierClosed(reason: 9, message: "Unable to authenticate"))
            throw error
        }
    }

    private func start() {
        reader = Task { [weak self, socket] in
            do {
                while !Task.isCancelled {
                    let frame = try await PierFrame(decoding: socket.receive())
                    guard let self else { return }
                    try await self.receive(frame)
                }
            } catch {
                await self?.finish(error as? PierClosed ?? PierClosed(reason: -1, message: "Connection lost"))
            }
        }
        if welcome.idleMs > 0 {
            heartbeat = Task { [weak self] in
                while let delay = await self?.beat() {
                    do { try await Task.sleep(for: delay) } catch { return }
                }
            }
        }
    }

    /// Returns the time until the next check, or nil once closed.
    private func beat() -> Duration? {
        guard closed == nil, closing == nil else { return nil }
        switch liveness.check(at: .now) {
        case .wait(let delay): return delay
        case .lost:
            finish(PierClosed(reason: -1, message: "Connection lost"))
            return nil
        case .ping:
            let ping = PierFrame(kind: .ping, id: nextID())
            liveness.sent(at: .now)
            // Never wait for the write: on a dead connection it may not return.
            Task { [weak self, socket] in
                do { try await socket.send(ping.encoded()) }
                catch { await self?.finish(PierClosed(reason: -1, message: "Connection lost")) }
            }
            return liveness.quiet
        }
    }

    private func receive(_ frame: PierFrame) async throws {
        guard closed == nil else { return }
        liveness.received(at: .now)
        switch frame.kind {
        case .close: finish(PierClosed(decoding: frame.payload))
        case .response:
            if frame.flags & 1 != 0 {
                complete(frame.id, .failure(PierError.response(frame.payload)))
            } else {
                complete(frame.id, .success(frame.payload))
            }
        case .push: onPush(frame)
        case .ping: try await send(.init(kind: .pong, id: frame.id))
        default: break
        }
    }

    public func request(command: UInt32, payload: Data = Data()) async throws -> Data {
        try await exchange(.request, command, payload)
    }

    public func notify(command: UInt32, payload: Data = Data()) async throws {
        try await send(.init(kind: .request, command: command, payload: payload))
    }

    public func setBackground(_ background: Bool) async throws {
        _ = try await request(command: 1, payload: Data([background ? 1 : 0]))
    }

    /// Returns the new expiry in Unix milliseconds or nil for no expiry.
    public func refresh(accessToken source: AccessToken? = nil) async throws -> UInt64? {
        let token = try await Self.credentials(source ?? accessToken)
        let reply = try await exchange(.refresh, 0, token)
        guard reply.count >= 8 else { throw PierError(code: "INTERNAL", message: "Invalid expiry") }
        let expiry: UInt64 = reply.readBigEndian(at: 0)
        return expiry == 0 ? nil : expiry
    }

    public func close() async {
        guard closed == nil, closing == nil else { return }
        let result = PierClosed(reason: 0, message: "Closed")
        closing = result
        try? await socket.send(PierFrame(kind: .close, payload: Data([0, 0])).encoded())
        finish(result)
    }

    private func nextID() -> UInt32 {
        repeat { sequence = sequence == .max ? 1 : sequence + 1 } while pending[sequence] != nil
        return sequence
    }

    private func send(_ frame: PierFrame) async throws {
        if let error = closed ?? closing { throw error }
        liveness.sent(at: .now)
        try await socket.send(frame.encoded())
    }

    private func exchange(_ kind: PierKind, _ command: UInt32, _ payload: Data) async throws -> Data {
        if let error = closed ?? closing { throw error }
        try Task.checkCancellation()
        let id = nextID()
        return try await withTaskCancellationHandler {
            try await withCheckedThrowingContinuation { continuation in
                let timer = Task { [weak self, timeout] in
                    do { try await Task.sleep(for: timeout) } catch { return }
                    await self?.complete(id, .failure(PierError(code: "DEADLINE_EXCEEDED", message: "Request timed out")))
                }
                pending[id] = Pending(continuation: continuation, timer: timer)
                Task {
                    guard pending[id] != nil else { return }
                    do { try await send(.init(kind: kind, command: command, id: id, payload: payload)) }
                    catch { complete(id, .failure(error)) }
                }
            }
        } onCancel: {
            Task { await self.complete(id, .failure(CancellationError())) }
        }
    }

    private func complete(_ id: UInt32, _ result: Result<Data, Error>) {
        guard let call = pending.removeValue(forKey: id) else { return }
        call.timer.cancel()
        call.continuation.resume(with: result)
    }

    private func finish(_ result: PierClosed) {
        guard closed == nil else { return }
        let error = closing ?? result
        closed = error
        heartbeat?.cancel()
        reader?.cancel()
        for id in pending.keys { complete(id, .failure(error)) }
        socket.close()
        onClose(error)
    }
}
