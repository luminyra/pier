import Foundation

/// A reconnecting user connection. Requests are never queued or replayed across sockets.
public actor PierConnection {
    public enum Event: Sendable {
        case connected(PierWelcome)
        case push(PierFrame)
        case refreshed(expiryMs: UInt64?)
        case retry(attempt: Int, delay: Duration, error: Error)
        case stopped(Error?)
    }

    private enum Signal: Sendable {
        case push(PierFrame)
        case closed(PierClosed)
    }

    private let url: URL
    private let accessToken: PierClient.AccessToken
    private let renew: PierClient.AccessToken
    private let socket: (@Sendable (URL) throws -> any PierSocket)?
    private let onEvent: @Sendable (Event) -> Void
    private let interval: Duration
    private let backoff: Duration
    private let maximum: Duration
    private let timeout: Duration
    private var generation: UUID?
    private var worker: Task<Void, Never>?
    private var refreshTask: Task<Void, Never>?
    private var client: PierClient?
    private var failures = 0
    private var background = false

    public init(url: URL, accessToken: @escaping PierClient.AccessToken,
                renew: PierClient.AccessToken? = nil, refreshInterval: Duration = .seconds(45),
                initialBackoff: Duration = .seconds(1), maximumBackoff: Duration = .seconds(30),
                timeout: Duration = .seconds(15),
                socket: (@Sendable (URL) throws -> any PierSocket)? = nil,
                onEvent: @escaping @Sendable (Event) -> Void = { _ in }) throws {
        guard refreshInterval > .zero, initialBackoff > .zero, maximumBackoff >= initialBackoff,
              timeout > .zero else { throw PierError(code: "INVALID_ARGUMENT", message: "Invalid interval") }
        self.url = url
        self.accessToken = accessToken
        self.renew = renew ?? accessToken
        self.interval = refreshInterval
        self.backoff = initialBackoff
        self.maximum = maximumBackoff
        self.timeout = timeout
        self.socket = socket
        self.onEvent = onEvent
    }

    deinit {
        worker?.cancel()
        refreshTask?.cancel()
    }

    /// Returns immediately. Wait for .connected before issuing requests.
    public func start() {
        guard generation == nil else { return }
        failures = 0
        connect(after: .zero, expired: false)
    }

    public func close() async {
        guard generation != nil else { return }
        generation = nil
        worker?.cancel()
        refreshTask?.cancel()
        let active = client
        client = nil
        onEvent(.stopped(nil))
        await active?.close()
    }

    public func request(command: UInt32, payload: Data = Data()) async throws -> Data {
        try await ready().request(command: command, payload: payload)
    }

    public func notify(command: UInt32, payload: Data = Data()) async throws {
        try await ready().notify(command: command, payload: payload)
    }

    public func setBackground(_ value: Bool) async throws {
        background = value
        try await client?.setBackground(value)
    }

    private func ready() throws -> PierClient {
        guard let client else { throw PierError(code: "UNAVAILABLE", message: "Not connected") }
        return client
    }

    private func connect(after delay: Duration, expired: Bool) {
        let id = UUID()
        generation = id
        let source = expired ? renew : accessToken
        worker = Task { [weak self, url, timeout, socket] in
            do {
                if delay > .zero { try await Task.sleep(for: delay) }
                let signals = AsyncStream<Signal>.makeStream()
                let active = try await PierClient.connect(
                    url: url, accessToken: source, timeout: timeout, socket: socket,
                    onPush: { signals.continuation.yield(.push($0)) },
                    onClose: { signals.continuation.yield(.closed($0)); signals.continuation.finish() }
                )
                guard await self?.install(active, id: id) == true else {
                    await active.close()
                    return
                }
                for await signal in signals.stream {
                    switch signal {
                    case .push(let frame): await self?.push(frame, id: id)
                    case .closed(let reason): await self?.disconnect(reason, id: id)
                    }
                }
                await active.close()
            } catch {
                await self?.disconnect(error, id: id)
            }
        }
    }

    private func push(_ frame: PierFrame, id: UUID) {
        if generation == id { onEvent(.push(frame)) }
    }

    private func install(_ active: PierClient, id: UUID) async -> Bool {
        guard generation == id else { return false }
        client = active
        if background {
            do { try await active.setBackground(true) }
            catch {
                await disconnect(error, id: id)
                return false
            }
        }
        guard generation == id else { return false }
        onEvent(.connected(active.welcome))
        refreshTask = Task { [weak self, interval, renew] in
            var delay = interval
            do {
                while !Task.isCancelled {
                    try await Task.sleep(for: delay)
                    let expiry = try await active.refresh(accessToken: renew)
                    await self?.refreshed(expiry, id: id)
                    if let expiry {
                        let remaining = Double(expiry) / 1000 - Date().timeIntervalSince1970
                        delay = min(interval, .seconds(max(1, remaining - min(45, remaining / 3))))
                    } else {
                        delay = interval
                    }
                }
            } catch {
                if !Task.isCancelled { await self?.disconnect(error, id: id) }
            }
        }
        return true
    }

    private func refreshed(_ expiry: UInt64?, id: UUID) {
        guard generation == id else { return }
        failures = 0
        onEvent(.refreshed(expiryMs: expiry))
    }

    private func disconnect(_ error: Error, id: UUID) async {
        guard generation == id else { return }
        generation = nil
        let active = client
        client = nil
        refreshTask?.cancel()
        let reason = error as? PierClosed
        let code = (error as? PierError)?.code ?? ""
        if reason?.shouldReconnect == false ||
            ["INVALID_ARGUMENT", "UNAUTHENTICATED", "MOOR_IDENTITY_CHANGED"].contains(code) {
            onEvent(.stopped(error))
        } else {
            let ceiling = min(maximum, backoff * (1 << min(failures, 16)))
            let delay = ceiling * Double.random(in: 0.5...1)
            failures += 1
            onEvent(.retry(attempt: failures, delay: delay, error: error))
            connect(after: delay, expired: reason?.reason == 2 || code == "PIER_UNAUTHORIZED")
        }
        await active?.close()
    }
}
