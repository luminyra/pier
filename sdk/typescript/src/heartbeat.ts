/**
 * Decides when to ping and when a silent connection is lost. Times are wall
 * clock milliseconds, which also advance while the device sleeps.
 */
export class Heartbeat {
  /** A third of the server's idle timeout. */
  readonly quiet: number
  /** Pier answers a ping only after the request it is forwarding, so allow the longer of the two. */
  readonly wait: number
  #sent: number
  #received: number
  #pinged?: number

  constructor(idleMs: number, timeoutMs: number, now: number) {
    this.quiet = Math.max(1, idleMs / 3)
    this.wait = Math.max(timeoutMs, this.quiet)
    this.#sent = this.#received = now
  }

  sent(now: number): void { this.#sent = now }

  /** Any frame proves that the connection is alive. */
  received(now: number): void {
    this.#received = now
    this.#pinged = undefined
  }

  /** Send a ping, give up, or check again after the returned milliseconds. */
  check(now: number): 'ping' | 'lost' | number {
    if (this.#pinged !== undefined) {
      const elapsed = now - this.#pinged
      if (elapsed >= 0 && elapsed < this.wait) return Math.min(this.quiet, this.wait - elapsed)
      if (elapsed >= 0 && elapsed <= this.wait + Math.min(1000, this.wait)) return 'lost'
      // The timer was suspended, so the answer had no chance. Ask again.
    } else {
      const due = Math.min(this.#sent, this.#received) + this.quiet - now
      if (due > 0 && due <= this.quiet) return due
    }
    this.#pinged = now
    return 'ping'
  }
}
