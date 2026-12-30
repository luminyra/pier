import Foundation

public enum PierKind: UInt8, Sendable {
    case auth = 1, authOK, ping, pong, request, response, push, close, refresh
}

extension Data {
    fileprivate mutating func appendBigEndian<T: FixedWidthInteger>(_ value: T) {
        Swift.withUnsafeBytes(of: value.bigEndian) { append(contentsOf: $0) }
    }

    func readBigEndian<T: FixedWidthInteger>(at offset: Int) -> T {
        withUnsafeBytes { T(bigEndian: $0.loadUnaligned(fromByteOffset: offset, as: T.self)) }
    }
}

public struct PierFrame: Sendable, Equatable {
    public let kind: PierKind
    public let flags: UInt16
    public let command: UInt32
    public let id: UInt32
    public let payload: Data

    public init(kind: PierKind, flags: UInt16 = 0, command: UInt32 = 0, id: UInt32 = 0, payload: Data = Data()) {
        self.kind = kind
        self.flags = flags
        self.command = command
        self.id = id
        self.payload = payload
    }

    public init(decoding bytes: Data) throws {
        guard bytes.count >= 16, bytes.first == 1,
              let kind = PierKind(rawValue: bytes[bytes.startIndex + 1]),
              let size = UInt32(exactly: bytes.count - 16), bytes.readBigEndian(at: 12) == size else {
            throw PierClosed(reason: 9, message: "Invalid Pier frame")
        }
        self.init(kind: kind, flags: bytes.readBigEndian(at: 2), command: bytes.readBigEndian(at: 4),
                  id: bytes.readBigEndian(at: 8), payload: Data(bytes.dropFirst(16)))
    }

    public func encoded() throws -> Data {
        guard let size = UInt32(exactly: payload.count) else {
            throw PierError(code: "INVALID_ARGUMENT", message: "Payload too large")
        }
        var bytes = Data([1, kind.rawValue])
        bytes.appendBigEndian(flags)
        bytes.appendBigEndian(command)
        bytes.appendBigEndian(id)
        bytes.appendBigEndian(size)
        bytes.append(payload)
        return bytes
    }
}

public struct PierWelcome: Sendable {
    public let idleMs: UInt32
    public let timeMs: UInt64
    public let session: String

    public init(decoding payload: Data) throws {
        guard payload.count >= 14 else { throw PierClosed(reason: 9, message: "Missing welcome") }
        let size: UInt16 = payload.readBigEndian(at: 12)
        guard payload.count >= 14 + Int(size),
              let session = String(data: payload.dropFirst(14).prefix(Int(size)), encoding: .utf8) else {
            throw PierClosed(reason: 9, message: "Invalid session")
        }
        self.idleMs = payload.readBigEndian(at: 0)
        self.timeMs = payload.readBigEndian(at: 4)
        self.session = session
    }
}

public struct PierClosed: Error {
    public let reason: Int
    public let message: String
    public var shouldReconnect: Bool { [-1, 2, 6, 7, 8].contains(reason) || (100..<500).contains(reason) }
    public var needsSignIn: Bool { [1, 500, 501, 502].contains(reason) }

    public init(reason: Int, message: String) {
        self.reason = reason
        self.message = message
    }

    public init(decoding payload: Data) {
        let reason: UInt16 = payload.count < 2 ? 0 : payload.readBigEndian(at: 0)
        self.init(reason: Int(reason), message: String(decoding: payload.dropFirst(2), as: UTF8.self))
    }
}

public struct PierError: Error {
    public let code: String
    public let message: String

    static func response(_ payload: Data) -> Self {
        if let fields = try? JSONSerialization.jsonObject(with: payload) as? [String: Any],
           let code = fields["code"] as? String {
            return .init(code: code, message: fields["message"] as? String ?? "")
        }
        return .init(code: "INTERNAL", message: "Pier request failed")
    }
}
