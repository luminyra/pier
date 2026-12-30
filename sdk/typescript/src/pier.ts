import { Heartbeat } from './heartbeat.js'

export const PierKind = {
  auth: 1, authOK: 2, ping: 3, pong: 4, request: 5, response: 6, push: 7, close: 8, refresh: 9,
} as const

export interface PierFrame {
  kind: number
  flags: number
  command: number
  id: number
  payload: Uint8Array
}

function view(bytes: Uint8Array): DataView {
  return new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength)
}

export function encodeFrame(frame: PierFrame): Uint8Array<ArrayBuffer> {
  const bytes = new Uint8Array(16 + frame.payload.length)
  const header = view(bytes)
  header.setUint8(0, 1)
  header.setUint8(1, frame.kind)
  header.setUint16(2, frame.flags)
  header.setUint32(4, frame.command)
  header.setUint32(8, frame.id)
  header.setUint32(12, frame.payload.length)
  bytes.set(frame.payload, 16)
  return bytes
}

export function decodeFrame(bytes: Uint8Array): PierFrame {
  const header = view(bytes)
  if (bytes.length < 16 || bytes[0] !== 1 || header.getUint32(12) !== bytes.length - 16) {
    throw new TypeError('Invalid Pier frame')
  }
  return {
    kind: bytes[1], flags: header.getUint16(2), command: header.getUint32(4),
    id: header.getUint32(8), payload: bytes.subarray(16),
  }
}

export interface PierWelcome {
  idleMs: number
  timeMs: number
  session: string
}

export function decodeWelcome(payload: Uint8Array): PierWelcome {
  const data = view(payload)
  if (payload.length < 14 || data.getUint16(12) > payload.length - 14) throw new TypeError('Invalid Pier welcome')
  return {
    idleMs: data.getUint32(0), timeMs: Number(data.getBigUint64(4)),
    session: new TextDecoder('utf-8', { fatal: true }).decode(payload.subarray(14, 14 + data.getUint16(12))),
  }
}

export class PierClosed extends Error {
  constructor(readonly reason: number, message: string) {
    super(message)
    this.name = 'PierClosed'
  }

  get shouldReconnect(): boolean {
    return [-1, 2, 6, 7, 8].includes(this.reason) || (this.reason >= 100 && this.reason < 500)
  }

  get needsSignIn(): boolean {
    return [1, 500, 501, 502].includes(this.reason)
  }
}

export function decodeClose(payload: Uint8Array): PierClosed {
  if (payload.length < 2) return new PierClosed(0, '')
  return new PierClosed(view(payload).getUint16(0), new TextDecoder().decode(payload.subarray(2)))
}

export class PierError extends Error {
  constructor(readonly code: string, message: string) {
    super(message)
    this.name = 'PierError'
  }
}

function responseError(payload: Uint8Array): PierError {
  try {
    const { code, message } = JSON.parse(new TextDecoder().decode(payload))
    if (typeof code === 'string') return new PierError(code, typeof message === 'string' ? message : '')
  } catch {
    // Older backends may send an empty error body.
  }
  return new PierError('INTERNAL', 'Pier request failed')
}

export interface PierOptions {
  url: string
  accessToken: string | (() => string | Promise<string>)
  timeoutMs?: number
  socket?: (url: string) => WebSocket
  onPush?: (frame: PierFrame) => void
  onClose?: (error: PierClosed) => void
}

async function credentials(source: PierOptions['accessToken']): Promise<Uint8Array> {
  const token = typeof source === 'function' ? await source() : source
  if (token && (typeof token !== 'string' || /\s|^(?:(?:[a-z0-9][a-z0-9-]*_)?(?:sk|rk|mk|mo|enroll)_|-----BEGIN)/i.test(token))) {
    throw new TypeError('Expected a user access token')
  }
  if (!token) throw new PierError('UNAUTHENTICATED', 'User token required')
  return new TextEncoder().encode(token)
}

/** One authenticated connection. The application owns reconnect and token rotation. */
export class PierClient {
  readonly #options: PierOptions
  readonly #socket: WebSocket
  readonly #timeout: number
  readonly #pending = new Map<number, (reply: PierFrame | Error) => void>()
  #heartbeat?: Heartbeat
  #timer?: ReturnType<typeof setTimeout>
  #sequence = 0
  #closed = false
  #welcome?: PierWelcome

  private constructor(options: PierOptions) {
    this.#options = options
    this.#timeout = options.timeoutMs ?? 15000
    const url = new URL(options.url)
    const local = ['localhost', '127.0.0.1', '[::1]'].includes(url.hostname)
    if (url.username || url.password || url.hash || url.searchParams.has('access_token') ||
        !(url.protocol === 'wss:' || (local && url.protocol === 'ws:'))) {
      throw new TypeError('Expected a secure WebSocket URL without credentials')
    }
    const endpoint = url.href
    this.#socket = options.socket ? options.socket(endpoint) : new WebSocket(endpoint)
    this.#socket.binaryType = 'arraybuffer'
    this.#socket.onerror = this.#socket.onclose = () => this.#finish(new PierClosed(-1, 'Connection lost'))
    this.#socket.onmessage = event => {
      let frame: PierFrame
      try {
        frame = decodeFrame(new Uint8Array(event.data))
      } catch {
        this.#finish(new PierClosed(9, 'Invalid Pier frame'))
        return
      }
      this.#heartbeat?.received(Date.now())
      if (frame.kind === PierKind.close) {
        this.#finish(decodeClose(frame.payload))
      } else if (!this.#welcome) {
        if (frame.kind !== PierKind.authOK) return this.#finish(new PierClosed(9, 'Expected AuthOK'))
        this.#pending.get(1)?.(frame)
      } else if (frame.kind === PierKind.response) {
        this.#pending.get(frame.id)?.(frame)
      } else if (frame.kind === PierKind.push) {
        this.#options.onPush?.(frame)
      } else if (frame.kind === PierKind.ping) {
        this.#sendControl(PierKind.pong, frame.id)
      }
    }
  }

  static async connect(options: PierOptions, signal?: AbortSignal): Promise<PierClient> {
    signal?.throwIfAborted()
    const payload = await credentials(options.accessToken)
    signal?.throwIfAborted()
    const client = new PierClient(options)
    const cancel = () => client.#finish(new PierClosed(0, 'Handshake cancelled'))
    signal?.addEventListener('abort', cancel, { once: true })
    try {
      const reply = await client.#exchange(id => {
        client.#socket.onopen = () => client.#sendControl(PierKind.auth, id, payload)
      })
      signal?.throwIfAborted()
      client.#welcome = decodeWelcome(reply)
      const { idleMs } = client.#welcome
      if (idleMs > 0) {
        client.#heartbeat = new Heartbeat(idleMs, client.#timeout, Date.now())
        client.#beat(client.#heartbeat)
      }
      return client
    } catch (error) {
      client.#finish(new PierClosed(9, 'Unable to authenticate'))
      throw error
    } finally {
      signal?.removeEventListener('abort', cancel)
    }
  }

  get welcome(): PierWelcome { return this.#welcome! }

  request(command: number, payload: Uint8Array): Promise<Uint8Array> {
    return this.#exchange(id => this.#send(PierKind.request, id, command, payload))
  }

  notify(command: number, payload: Uint8Array): void {
    this.#send(PierKind.request, 0, command, payload)
  }

  async setBackground(background: boolean): Promise<void> {
    await this.request(1, Uint8Array.of(background ? 1 : 0))
  }

  /** Returns the new expiry in Unix milliseconds, or null for no expiry. */
  async refresh(source = this.#options.accessToken): Promise<number | null> {
    const token = await credentials(source)
    const response = await this.#exchange(id => this.#send(PierKind.refresh, id, 0, token))
    if (response.length < 8) throw new TypeError('Invalid Pier expiry')
    return Number(view(response).getBigUint64(0)) || null
  }

  close(): void {
    if (this.#closed) return
    try {
      this.#send(PierKind.close, 0, 0, new Uint8Array(2))
    } finally {
      this.#finish(new PierClosed(0, 'Closed'))
    }
  }

  #beat(heartbeat: Heartbeat): void {
    const action = heartbeat.check(Date.now())
    if (action === 'lost') return this.#finish(new PierClosed(-1, 'Connection lost'))
    if (action === 'ping') this.#sendControl(PierKind.ping, this.#id())
    if (this.#closed) return
    this.#timer = setTimeout(() => this.#beat(heartbeat), action === 'ping' ? heartbeat.quiet : action)
  }

  #id(): number {
    do {
      this.#sequence = this.#sequence === 0xffffffff ? 1 : this.#sequence + 1
    } while (this.#pending.has(this.#sequence))
    return this.#sequence
  }

  #send(kind: number, id: number, command = 0, payload: Uint8Array = new Uint8Array()): void {
    if (this.#closed) throw new PierClosed(0, 'Closed')
    this.#socket.send(encodeFrame({ kind, flags: 0, command, id, payload }))
    this.#heartbeat?.sent(Date.now())
  }

  #sendControl(kind: number, id: number, payload?: Uint8Array): void {
    try {
      this.#send(kind, id, 0, payload)
    } catch {
      this.#finish(new PierClosed(-1, 'Connection lost'))
    }
  }

  #exchange(send: (id: number) => void): Promise<Uint8Array> {
    return new Promise((resolve, reject) => {
      const id = this.#id()
      const finish = (reply: PierFrame | Error) => {
        clearTimeout(timer)
        this.#pending.delete(id)
        if (reply instanceof Error) reject(reply)
        else if (reply.flags & 1) reject(responseError(reply.payload))
        else resolve(reply.payload)
      }
      const timer = setTimeout(() => finish(new PierError('DEADLINE_EXCEEDED', 'Request timed out')), this.#timeout)
      this.#pending.set(id, finish)
      try {
        send(id)
      } catch (error) {
        finish(error instanceof Error ? error : new Error('Send failed'))
      }
    })
  }

  #finish(error: PierClosed): void {
    if (this.#closed) return
    this.#closed = true
    clearTimeout(this.#timer)
    for (const finish of this.#pending.values()) finish(error)
    this.#socket.onopen = this.#socket.onmessage = this.#socket.onerror = this.#socket.onclose = null
    this.#socket.close()
    this.#options.onClose?.(error)
  }
}
