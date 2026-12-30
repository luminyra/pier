import Foundation
#if canImport(FoundationNetworking)
import FoundationNetworking
#endif

/// Each receive returns one binary message. Closing must unblock pending operations.
public protocol PierSocket: Sendable {
    func send(_ bytes: Data) async throws
    func receive() async throws -> Data
    func close()
}

private final class RejectRedirects: NSObject, URLSessionTaskDelegate {
    func urlSession(_ session: URLSession, task: URLSessionTask,
                    willPerformHTTPRedirection response: HTTPURLResponse, newRequest request: URLRequest,
                    completionHandler: @escaping @Sendable (URLRequest?) -> Void) {
        completionHandler(nil)
    }
}

final class WebSocket: PierSocket {
    private let session: URLSession
    private let task: URLSessionWebSocketTask

    init(url: URL) {
        let config = URLSessionConfiguration.ephemeral
        config.httpShouldSetCookies = false
        config.urlCredentialStorage = nil
        config.urlCache = nil
        session = URLSession(configuration: config, delegate: RejectRedirects(), delegateQueue: nil)
        task = session.webSocketTask(with: url)
        task.resume()
    }

    func send(_ bytes: Data) async throws {
        try await task.send(.data(bytes))
    }

    func receive() async throws -> Data {
        guard case .data(let data) = try await task.receive() else {
            throw PierClosed(reason: 9, message: "Expected binary message")
        }
        return data
    }

    func close() {
        task.cancel(with: .normalClosure, reason: nil)
        session.invalidateAndCancel()
    }
}
