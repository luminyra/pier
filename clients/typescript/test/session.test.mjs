import test from 'node:test'
import assert from 'node:assert/strict'
import { setImmediate } from 'node:timers/promises'
import { PierClosed, PierKind, PierSession, decodeFrame, encodeFrame } from '@luminyra/pier'

function managed(t, overrides = {}) {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'], now: 100000 })
  const sockets = []
  const choices = []
  const disconnected = []
  const errors = []
  const session = new PierSession({
    url: 'wss://gateway.test/ws',
    token: fresh => {
      choices.push(fresh)
      return { accessToken: fresh ? 'fresh' : 'initial', expiresAt: Date.now() + 10000 }
    },
    socket() {
      const ws = {
        sent: [],
        close() { this.closed = true },
        receive(kind, id, payload) {
          this.onmessage({ data: encodeFrame({ kind, flags: 0, command: 0, id, payload }).buffer })
        },
        send(data) {
          const frame = decodeFrame(data)
          this.sent.push(frame)
          if (frame.kind === PierKind.auth) {
            queueMicrotask(() => this.receive(PierKind.authOK, frame.id, new Uint8Array(14)))
          }
          if (frame.kind === PierKind.refresh) {
            queueMicrotask(() => this.receive(PierKind.response, frame.id, new Uint8Array(8)))
          }
        },
      }
      sockets.push(ws)
      queueMicrotask(() => ws.onopen())
      return ws
    },
    onDisconnect: error => disconnected.push(error.reason),
    onError: error => errors.push(error),
    ...overrides,
  })
  t.after(() => session.close())
  session.start()
  session.start()
  return { session, sockets, choices, disconnected, errors }
}

test('refreshes in band and honors a non-expiring response', async t => {
  const { sockets, choices, errors } = managed(t)
  await setImmediate()
  t.mock.timers.tick(5000)
  await setImmediate()
  t.mock.timers.tick(20000)
  await setImmediate()
  assert.deepEqual(errors, [])
  assert.deepEqual(choices, [false, true])
  assert.equal(sockets.length, 1)
  assert.equal(sockets[0].sent[1].kind, PierKind.refresh)
  assert.equal(new TextDecoder().decode(sockets[0].sent[1].payload), 'fresh')
})

test('reconnects after expiry with a fresh token, never replays a pending request and stops on replacement', async t => {
  const { session, sockets, choices, disconnected } = managed(t)
  await setImmediate()
  const pending = session.current.request(100, new Uint8Array())
  sockets[0].receive(PierKind.close, 0, Uint8Array.of(0, 2))
  await assert.rejects(pending, PierClosed)
  assert.equal(session.current, undefined)
  t.mock.timers.tick(500)
  await setImmediate()
  assert.deepEqual(choices, [false, true])
  assert.deepEqual(sockets[1].sent.map(frame => frame.kind), [PierKind.auth])
  sockets[1].receive(PierKind.close, 0, Uint8Array.of(0, 3))
  t.mock.timers.tick(60000)
  await setImmediate()
  assert.deepEqual(disconnected, [2, 3])
  assert.equal(sockets.length, 2)
  assert.equal(session.current, undefined)
})

test('renews a short-lived token before it expires', async t => {
  const { sockets } = managed(t, {
    token: () => ({ accessToken: 'short', expiresAt: Date.now() + 500 }),
  })
  await setImmediate()
  t.mock.timers.tick(250)
  await setImmediate()
  assert.deepEqual(sockets[0].sent.map(frame => frame.kind), [PierKind.auth, PierKind.refresh])
})

test('close cancels a scheduled reconnect', async t => {
  const { session, sockets, choices } = managed(t)
  await setImmediate()
  sockets[0].onerror()
  session.close()
  t.mock.timers.tick(30000)
  await setImmediate()
  assert.deepEqual(choices, [false])
})

test('close cancels a pending handshake', async t => {
  const socket = { close() { this.closed = true } }
  const { session, errors } = managed(t, { socket: () => socket })
  await setImmediate()
  session.close()
  await setImmediate()
  assert.ok(socket.closed)
  assert.equal(session.current, undefined)
  assert.deepEqual(errors, [])
})

test('late listeners survive reconnect and detach independently, including async failures', async t => {
  const { session, sockets, errors } = managed(t)
  await setImmediate()
  const events = []
  const remove = session.subscribe({
    onConnected: client => events.push(client === session.current),
    onDisconnect: error => events.push(error.reason),
    onPush: frame => events.push(frame.payload[0]),
  })
  session.subscribe({ onPush() { throw new Error('sync') } })
  session.subscribe({ async onPush() { throw new Error('async') } })
  sockets[0].receive(PierKind.push, 0, Uint8Array.of(10))
  sockets[0].receive(PierKind.close, 0, Uint8Array.of(0, 2))
  t.mock.timers.tick(500)
  await setImmediate()
  sockets[1].receive(PierKind.push, 0, Uint8Array.of(11))
  remove()
  sockets[1].receive(PierKind.push, 0, Uint8Array.of(12))
  await setImmediate()
  assert.deepEqual(events, [true, 10, 2, true, 11])
  assert.deepEqual(errors.map(error => error.message).sort(), ['async', 'async', 'async', 'sync', 'sync', 'sync'])
})

test('reinstates the background flag after reconnect', async t => {
  const { session, sockets, errors } = managed(t)
  await session.setBackground(true)
  for (let index = 0; index < 2; index++) {
    await setImmediate()
    const request = sockets[index].sent[1]
    assert.equal(request.command, 1)
    assert.deepEqual([...request.payload], [1])
    sockets[index].receive(PierKind.response, request.id, new Uint8Array())
    if (!index) {
      sockets[0].receive(PierKind.close, 0, Uint8Array.of(0, 2))
      t.mock.timers.tick(500)
    }
  }
  assert.deepEqual(errors, [])
})
