import { PierClient, PierSession } from '@luminyra/pier'

declare const url: string
const client = await PierClient.connect({ url, accessToken: 'example' })
const response: Uint8Array = await client.request(300, new Uint8Array())
// @ts-expect-error Payloads must be bytes.
client.notify(300, 'payload')
const session = new PierSession({ url, token: async () => ({ accessToken: 'example', expiresAt: Date.now() + 600000 }) })
session.close()

const unsubscribe: () => void = session.subscribe({ onPush: frame => frame.payload.byteLength })
await session.setBackground(true)
unsubscribe()
