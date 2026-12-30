import test from 'node:test'
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import {
  PierClient, PierClosed, PierKind, decodeClose, decodeFrame, decodeWelcome, encodeFrame,
} from '@luminyra/pier'
import { Heartbeat } from '../dist/heartbeat.js'

const vectors = JSON.parse(readFileSync(new URL('./vectors.json', import.meta.url), 'utf8'))
const hex = value => new Uint8Array(Buffer.from(value, 'hex'))
const url = 'wss://gateway.test/ws'

test('binary protocol matches moor wire format fixtures', () => {
  for (const { name, bytes, payload, ...header } of vectors.frames) {
    const frame = { ...header, payload: hex(payload) }
    assert.deepEqual(decodeFrame(hex(bytes)), frame, name)
    assert.deepEqual(encodeFrame(frame), hex(bytes), name)
  }
  for (const sample of vectors.closes) {
    const reason = decodeClose(hex(sample.payload))
    assert.equal(reason.reason, sample.reason)
    assert.equal(reason.message, sample.parsedText)
    assert.equal(reason.shouldReconnect, sample.reconnect)
  }
  const { payload, ...welcome } = vectors.welcome
  assert.deepEqual(decodeWelcome(hex(payload)), welcome)
  assert.throws(() => decodeFrame(hex(vectors.frames[0].bytes).slice(0, -1)), TypeError)
  assert.throws(() => decodeWelcome(hex(payload).slice(0, -1)), TypeError)
})

function connection({ welcome = hex(vectors.welcome.payload), pong = false, ...options } = {}) {
  const sent = []
  const receive = (kind, id, payload, flags = 0) => ws.onmessage({
    data: encodeFrame({ kind, id, command: 0, payload, flags }).buffer,
  })
  const ws = {
    send(data) {
      const frame = decodeFrame(data)
      sent.push(frame)
      if (frame.kind === PierKind.auth) {
        queueMicrotask(() => receive(PierKind.authOK, frame.id, welcome))
      }
      if (frame.kind === PierKind.ping && pong) queueMicrotask(() => receive(PierKind.pong, frame.id, hex('')))
      if (frame.kind === PierKind.refresh) {
        queueMicrotask(() => receive(PierKind.response, frame.id, hex(vectors.expiry.payload)))
      }
    },
    close() { this.closed = true },
  }
  const ready = PierClient.connect({
    url, accessToken: 'token', timeoutMs: 200,
    socket(endpoint) {
      assert.equal(endpoint, url)
      queueMicrotask(() => ws.onopen())
      return ws
    },
    ...options,
  })
  return { sent, ready, receive, ws }
}

test('Pier authenticates, routes concurrent replies by ID, receives pushes and refreshes in band', async t => {
  const pushes = []
  const { sent, ready, receive, ws } = connection({ onPush: frame => pushes.push(frame) })
  const client = await ready
  t.after(() => client.close())
  assert.equal(ws.binaryType, 'arraybuffer')
  assert.equal(client.welcome.session, vectors.welcome.session)
  assert.equal(new TextDecoder().decode(sent[0].payload), 'token')
  const a = client.request(100, hex('01'))
  const b = client.request(200, hex('02'))
  receive(PierKind.response, sent[2].id, hex('bb'))
  receive(PierKind.push, 0, hex('33'))
  receive(PierKind.response, sent[1].id, hex('aa'))
  assert.deepEqual(await Promise.all([a, b]), [hex('aa'), hex('bb')])
  assert.deepEqual(pushes[0].payload, hex('33'))
  client.notify(300, hex('03'))
  assert.equal(sent.at(-1).id, 0)
  const background = client.setBackground(true)
  assert.deepEqual(sent.at(-1).payload, hex('01'))
  receive(PierKind.response, sent.at(-1).id, hex(''))
  await background
  assert.equal(await client.refresh(async () => 'fresh'), vectors.expiry.ms)
  assert.equal(new TextDecoder().decode(sent.at(-1).payload), 'fresh')
  client.close()
  assert.ok(ws.closed)
  assert.equal(sent.at(-1).kind, PierKind.close)
  await assert.rejects(client.request(100, hex('')), PierClosed)
})

test('Pier separates RPC errors, timeouts and terminal sign-out', async t => {
  let closed
  const { ready, receive, sent } = connection({ timeoutMs: 20, onClose: event => { closed = event } })
  const client = await ready
  t.after(() => client.close())
  const failed = client.request(101, hex(''))
  const error = vectors.frames.find(frame => frame.kind === PierKind.response && frame.flags === 1)
  receive(PierKind.response, sent.at(-1).id, hex(error.payload), 1)
  await assert.rejects(failed, { name: 'PierError', code: 'NOT_FOUND' })
  await assert.rejects(client.request(102, hex('')), { name: 'PierError', code: 'DEADLINE_EXCEEDED' })
  const pending = client.request(103, hex(''))
  receive(PierKind.close, 0, hex(vectors.closes.find(c => c.reason === 500).payload))
  await assert.rejects(pending, { name: 'PierClosed', reason: 500 })
  assert.ok(closed.needsSignIn)
  assert.equal(closed.shouldReconnect, false)
})

test('Pier cleans up a stalled handshake and rejects cleartext URLs', async () => {
  const socket = { close() { this.closed = true } }
  await assert.rejects(connection({ timeoutMs: 10, socket: () => socket }).ready, { code: 'DEADLINE_EXCEEDED' })
  assert.ok(socket.closed)
  await assert.rejects(connection({ url: 'ws://gateway.test/ws' }).ready, TypeError)
  for (const accessToken of ['sk_example', 'ward_sk_example', 'till_sk_example', 'parley_sk_example', 'berth_enroll_example', 'my-app_enroll_example']) {
    await assert.rejects(connection({ accessToken }).ready, TypeError)
  }
})

function welcomeWithIdle(ms) {
  const bytes = new Uint8Array(15)
  new DataView(bytes.buffer).setUint32(0, ms)
  bytes[13] = 1
  bytes[14] = 65
  return bytes
}

test('a transport that goes silent closes with the reconnectable reason, even while sending', async t => {
  let lost
  const closed = new Promise(resolve => { lost = resolve })
  const { ready, sent, ws } = connection({ welcome: welcomeWithIdle(90), timeoutMs: 40, onClose: lost })
  const client = await ready
  const chatter = setInterval(() => { if (!ws.closed) client.notify(1, hex('')) }, 5)
  t.after(() => {
    clearInterval(chatter)
    client.close()
  })
  const reason = await closed
  assert.equal(reason.reason, -1)
  assert.ok(reason.shouldReconnect)
  assert.ok(ws.closed)
  assert.ok(sent.some(frame => frame.kind === PierKind.ping))
})

test('a quiet connection that answers pings stays open', async () => {
  let closed
  const { ready, sent } = connection({ welcome: welcomeWithIdle(90), timeoutMs: 40, pong: true, onClose: e => { closed = e } })
  const client = await ready
  await new Promise(resolve => setTimeout(resolve, 400))
  assert.equal(closed, undefined)
  assert.ok(sent.filter(frame => frame.kind === PierKind.ping).length >= 2)
  client.close()
})

test('heartbeat rules', () => {
  // Kotlin and Swift test the same table: 90 s idle timeout, 15 s request timeout.
  const start = () => new Heartbeat(90_000, 15_000, 0)
  let beat = start()
  assert.equal(beat.check(0), 30_000)
  beat.sent(29_000) // Sending alone does not prove that anything arrives.
  assert.equal(beat.check(30_000), 'ping')
  assert.equal(beat.check(59_000), 1000)
  assert.equal(beat.check(60_000), 'lost')
  beat = start()
  beat.received(29_000) // The server still needs a sign of life.
  assert.equal(beat.check(30_000), 'ping')
  beat.sent(30_000)
  beat.received(31_000) // Any frame, not only a pong.
  assert.equal(beat.check(45_000), 15_000)
  beat = start()
  assert.equal(beat.check(30_000), 'ping')
  assert.equal(beat.check(3_600_000), 'ping') // Slept for an hour: a fresh ping first.
  assert.equal(beat.check(3_629_000), 1000)
  assert.equal(beat.check(3_630_000), 'lost')
  assert.equal(new Heartbeat(90_000, 60_000, 0).wait, 60_000)
})
