import test from 'node:test'
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import {
  PierClient, PierClosed, PierKind, decodeClose, decodeFrame, decodeWelcome, encodeFrame,
} from '@luminyra/pier'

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

function connection(options = {}) {
  const sent = []
  const receive = (kind, id, payload, flags = 0) => ws.onmessage({
    data: encodeFrame({ kind, id, command: 0, payload, flags }).buffer,
  })
  const ws = {
    send(data) {
      const frame = decodeFrame(data)
      sent.push(frame)
      if (frame.kind === PierKind.auth) {
        queueMicrotask(() => receive(PierKind.authOK, frame.id, hex(vectors.welcome.payload)))
      }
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
  for (const accessToken of ['sk_example', 'ward_sk_example', 'till_sk_example', 'parley_sk_example']) {
    await assert.rejects(connection({ accessToken }).ready, TypeError)
  }
})
