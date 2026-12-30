import { PierClient, PierClosed, PierError, type PierFrame, type PierOptions } from './pier.js'

export interface PierToken {
  accessToken: string
  /** Unix milliseconds, or null for a token without expiry. */
  expiresAt: number | null
}

export interface PierListener {
  onPush?: (frame: PierFrame) => void
  onConnected?: (client: PierClient) => void
  onDisconnect?: (error: PierClosed) => void
}

export interface PierSessionOptions extends Omit<PierOptions, 'accessToken' | 'onClose'>, PierListener {
  /** On refresh or expiry fetch a fresh token for the same user and device. */
  token: (fresh: boolean, signal: AbortSignal) => PierToken | Promise<PierToken>
  onError?: (error: unknown) => void
}

/** Owns a series of connections. Never buffers or replays application requests. */
export class PierSession {
  readonly #options: PierSessionOptions
  #controller?: AbortController
  #current?: PierClient
  #timer?: ReturnType<typeof setTimeout>
  #attempts = 0
  #connectedAt = 0
  readonly #listeners = new Set<PierListener>()
  #background = false

  constructor(options: PierSessionOptions) {
    this.#options = options
  }

  get current(): PierClient | undefined { return this.#current }

  /** The registration survives reconnects. A late subscriber sees the current connection. */
  subscribe(listener: PierListener): () => void {
    const registration = { ...listener }
    this.#listeners.add(registration)
    if (this.#current) this.#invoke(() => registration.onConnected?.(this.#current!))
    return () => { this.#listeners.delete(registration) }
  }

  async setBackground(value: boolean): Promise<void> {
    this.#background = value
    await this.#current?.setBackground(value)
  }

  #invoke(callback: () => void): void {
    try {
      Promise.resolve(callback()).catch(error => this.#options.onError?.(error))
    } catch (error) {
      this.#options.onError?.(error)
    }
  }

  #emit(callback: (listener: PierListener) => void): void {
    for (const listener of [this.#options, ...this.#listeners]) this.#invoke(() => callback(listener))
  }

  start(): void {
    if (this.#controller) return
    this.#controller = new AbortController()
    this.#attempts = 0
    void this.#connect(this.#controller.signal, false)
  }

  close(): void {
    const controller = this.#controller
    const client = this.#current
    this.#controller = undefined
    this.#current = undefined
    clearTimeout(this.#timer)
    controller?.abort()
    client?.close()
  }

  async #connect(signal: AbortSignal, fresh: boolean): Promise<void> {
    const options = this.#options
    let client: PierClient
    let token: PierToken
    try {
      token = await options.token(fresh, signal)
      if (signal.aborted) return
      if (token.expiresAt !== null && !(token.expiresAt > Date.now())) {
        throw new PierError('UNAUTHENTICATED', 'Expired user token')
      }
      client = await PierClient.connect({
        url: options.url, socket: options.socket, timeoutMs: options.timeoutMs,
        accessToken: token.accessToken, onPush: frame => {
          if (!signal.aborted && client === this.#current) this.#emit(listener => listener.onPush?.(frame))
        },
        onClose: reason => {
          // Handshake errors are handled by connect's rejection below.
          if (!signal.aborted && client && client === this.#current) {
            this.#current = undefined
            if (Date.now() - this.#connectedAt >= 30000) this.#attempts = 0
            this.#disconnected(signal, reason)
          }
        },
      }, signal)
    } catch (error) {
      if (signal.aborted) return
      if (error instanceof PierClosed) return this.#disconnected(signal, error)
      if (error instanceof PierError && error.code === 'DEADLINE_EXCEEDED') {
        return this.#disconnected(signal, new PierClosed(-1, error.message))
      }
      this.close()
      options.onError?.(error)
      return
    }
    if (signal.aborted) return client.close()
    this.#current = client
    this.#connectedAt = Date.now()
    this.#scheduleRefresh(client, token.expiresAt, signal)
    if (this.#background) this.#invoke(() => client.setBackground(true))
    this.#emit(listener => listener.onConnected?.(client))
  }

  #disconnected(signal: AbortSignal, reason: PierClosed): void {
    clearTimeout(this.#timer)
    if (reason.shouldReconnect) {
      const ceiling = Math.min(30000, 500 * 2 ** this.#attempts++)
      const delay = ceiling * (0.5 + Math.random() / 2)
      this.#timer = setTimeout(() => void this.#connect(signal, reason.reason === 2), delay)
    } else {
      this.close()
    }
    this.#emit(listener => listener.onDisconnect?.(reason))
  }

  #scheduleRefresh(client: PierClient, expiry: number | null, signal: AbortSignal): void {
    if (expiry === null) return
    const remaining = expiry - Date.now()
    const delay = Math.max(1, remaining - Math.min(60000, remaining / 2))
    // Avoid timer overflow for very long-lived tokens.
    this.#timer = setTimeout(() => {
      if (client !== this.#current) return
      if (delay > 2147483647) this.#scheduleRefresh(client, expiry, signal)
      else void this.#refresh(client, expiry, signal)
    }, Math.min(2147483647, delay))
  }

  async #refresh(client: PierClient, expiry: number, signal: AbortSignal): Promise<void> {
    try {
      const token = await this.#options.token(true, signal)
      if (client !== this.#current) return
      const next = await client.refresh(token.accessToken)
      if (client === this.#current) this.#scheduleRefresh(client, next, signal)
    } catch (error) {
      if (client !== this.#current) return
      if (error instanceof PierError && error.code === 'MOOR_IDENTITY_CHANGED') {
        this.close()
      } else if (Date.now() < expiry) {
        this.#timer = setTimeout(() => {
          if (client === this.#current) void this.#refresh(client, expiry, signal)
        }, Math.max(1000, Math.min(5000, (expiry - Date.now()) / 2)))
      }
      this.#options.onError?.(error)
    }
  }
}
