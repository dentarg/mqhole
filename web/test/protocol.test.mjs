// Protocol tests against a running broker:
//   MQHOLE_WS_URL=ws://localhost/ws/amqp node --test web/test/
import assert from "node:assert/strict"
import { after, before, test } from "node:test"
import { AMQPWebSocketClient } from "../site/vendor/amqp-websocket-client.mjs"
import { PassphraseError, Receiver, generateName, generatePassphrase, queueName, send } from "../site/mqhole.js"

const url = process.env.MQHOLE_WS_URL ?? "ws://localhost/ws/amqp"
let client

before(async () => {
  client = new AMQPWebSocketClient({ url, vhost: "/", username: "mqhole", password: "mqhole" })
  await client.connect()
})
after(() => client.close())

function randomBlob(size) {
  const bytes = new Uint8Array(size)
  for (let i = 0; i < size; i += 65536) crypto.getRandomValues(bytes.subarray(i, i + 65536))
  return new Blob([bytes])
}

// Resolves with the first transfer or error the receiver reports.
async function receiveOne(name, passphrase) {
  let settle
  const result = new Promise((resolve) => (settle = resolve))
  const receiver = new Receiver(client, name, {
    passphrase,
    onTransfer: (manifest, blob) => settle({ manifest, blob }),
    onError: (error) => settle({ error }),
  })
  await receiver.start()
  const outcome = await result
  await receiver.stop()
  return outcome
}

async function assertSameBytes(actual, expected) {
  assert.deepEqual(new Uint8Array(await actual.arrayBuffer()), new Uint8Array(await expected.arrayBuffer()))
}

test("queue names match the CLI", async () => {
  assert.equal(await queueName("demo"), "mqhole.v1.2a97516c354b68848cdbd8f54a226a0a55b21ed138e207ad6c5cbb9c00aa5aea")
})

test("generated names and passphrases", () => {
  assert.match(generateName(), /^[a-z2-9]{4}-[a-z2-9]{4}-[a-z2-9]{4}$/)
  assert.match(generatePassphrase(), /^[A-Za-z0-9_-]{32}$/)
})

test("sends and receives a multi-chunk file", async () => {
  const name = generateName()
  const data = randomBlob(3 * 128 * 1024 + 123)
  const progress = []
  const manifest = await send(client, name, data, { sourceName: "data.bin", onProgress: (sent) => progress.push(sent) })
  assert.deepEqual(progress, [131072, 262144, 393216, 393339])

  const { manifest: received, blob, error } = await receiveOne(name)
  assert.ifError(error)
  assert.equal(received.id, manifest.id)
  assert.equal(received.source_name, "data.bin")
  await assertSameBytes(blob, data)
})

test("sends text without a source name", async () => {
  const name = generateName()
  await send(client, name, new Blob(["hej 👋\n"]))
  const { manifest, blob } = await receiveOne(name)
  assert.equal(manifest.source_name, undefined)
  assert.equal(await blob.text(), "hej 👋\n")
})

test("sends an empty file", async () => {
  const name = generateName()
  await send(client, name, new Blob([]), { sourceName: "empty" })
  const { blob } = await receiveOne(name)
  assert.equal(blob.size, 0)
})

test("encrypted transfer needs the passphrase and stays queued until it is given", async () => {
  const name = generateName()
  const passphrase = generatePassphrase()
  const data = randomBlob(200_000)
  await send(client, name, data, { sourceName: "secret.bin", passphrase })

  const missing = await receiveOne(name)
  assert.ok(missing.error instanceof PassphraseError, missing.error?.message)

  const wrong = await receiveOne(name, "wrong")
  assert.ok(wrong.error instanceof PassphraseError, wrong.error?.message)

  const { blob, error } = await receiveOne(name, passphrase)
  assert.ifError(error)
  await assertSameBytes(blob, data)
})

test("consecutive transfers arrive in order", async () => {
  const name = generateName()
  await send(client, name, new Blob(["one"]))
  await send(client, name, new Blob(["two"]))
  const texts = []
  let done
  const finished = new Promise((resolve) => (done = resolve))
  const receiver = new Receiver(client, name, {
    onTransfer: async (_manifest, blob) => {
      texts.push(await blob.text())
      if (texts.length === 2) done()
    },
  })
  await receiver.start()
  await finished
  await receiver.stop()
  assert.deepEqual(texts, ["one", "two"])
})

test("the public user cannot touch other queues", async () => {
  const channel = await client.channel()
  await assert.rejects(channel.queueDeclare("not-mqhole"), /ACCESS_REFUSED|access refused|403/i)
})
