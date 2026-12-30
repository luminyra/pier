package dev.luminyra.pier

/**
 * Decides when to ping and when a silent connection is lost. Times are wall
 * clock milliseconds, which also advance while the device sleeps.
 */
internal class Heartbeat(idleMs: Long, timeoutMs: Long, now: Long) {
    sealed interface Action {
        data object Ping : Action
        data object Lost : Action
        data class Wait(val ms: Long) : Action
    }

    /** A third of the server's idle timeout. */
    val quiet = maxOf(1L, idleMs / 3)
    /** Pier answers a ping only after the request it is forwarding, so allow the longer of the two. */
    val wait = maxOf(timeoutMs, quiet)
    private var sent = now
    private var received = now
    private var pinged: Long? = null

    @Synchronized fun sent(now: Long) { sent = now }

    /** Any frame proves that the connection is alive. */
    @Synchronized fun received(now: Long) {
        received = now
        pinged = null
    }

    /** Send a ping, give up, or check again after a while. */
    @Synchronized fun check(now: Long): Action {
        val last = pinged
        if (last != null) {
            val elapsed = now - last
            if (elapsed in 0..<wait) return Action.Wait(minOf(quiet, wait - elapsed))
            if (elapsed in wait..wait + minOf(1000, wait)) return Action.Lost
            // The timer was suspended, so the answer had no chance. Ask again.
        } else {
            val due = minOf(sent, received) + quiet - now
            if (due in 1..quiet) return Action.Wait(due)
        }
        pinged = now
        return Action.Ping
    }
}
