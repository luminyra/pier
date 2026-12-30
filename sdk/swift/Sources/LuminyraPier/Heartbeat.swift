/// Decides when to ping and when a silent connection is lost. The clock also advances while the device sleeps.
struct Heartbeat {
    typealias Instant = ContinuousClock.Instant
    enum Action: Equatable { case ping, lost, wait(Duration) }

    /// A third of the server's idle timeout.
    let quiet: Duration
    /// Pier answers a ping only after the request it is forwarding, so allow the longer of the two.
    let wait: Duration
    private var sent: Instant
    private var received: Instant
    private var pinged: Instant?

    init(idle: Duration, timeout: Duration, now: Instant) {
        quiet = max(.milliseconds(1), idle / 3)
        wait = max(timeout, quiet)
        sent = now
        received = now
    }

    mutating func sent(at now: Instant) { sent = now }

    /// Any frame proves that the connection is alive.
    mutating func received(at now: Instant) {
        received = now
        pinged = nil
    }

    /// Send a ping, give up, or check again after a while.
    mutating func check(at now: Instant) -> Action {
        if let pinged {
            let elapsed = pinged.duration(to: now)
            if elapsed < wait { return .wait(min(quiet, wait - elapsed)) }
            if elapsed <= wait + min(.seconds(1), wait) { return .lost }
            // The timer was suspended, so the answer had no chance. Ask again.
        } else {
            let due = now.duration(to: min(sent, received).advanced(by: quiet))
            if due > .zero { return .wait(due) }
        }
        pinged = now
        return .ping
    }
}
