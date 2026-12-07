// Protocol tests against a running broker:
//   MQHOLE_URL=http://localhost/ node --test test/protocol.test.mjs
import assert from "node:assert/strict"
import { after, test } from "node:test"
import { Broker, RoleTakenError } from "../site/broker.js"
import { AMQPWebSocketClient } from "../site/vendor/amqp-websocket-client.mjs"
import { PassphraseError, Receiver, declareQueue, generateName, generatePassphrase, queueName, send } from "../site/mqhole.js"

const url = process.env.MQHOLE_URL ?? "http://localhost/"
const broker = new Broker(url)
const clients = []
after(() => Promise.all(clients.map((client) => client.close())))

const refused = /ACCESS_REFUSED|access refused|403/i

async function connect(role, name) {
  const client = await broker.connect(role, await queueName(name))
  clients.push(client)
  return client
}

// A new wormhole with its sender and receiver connected
async function wormhole() {
  const name = generateName()
  return { name, sender: await connect("send", name), receiver: await connect("receive", name) }
}

function randomBlob(size) {
  const bytes = new Uint8Array(size)
  for (let i = 0; i < size; i += 65536) crypto.getRandomValues(bytes.subarray(i, i + 65536))
  return new Blob([bytes])
}

// Resolves with the first transfer or error the receiver reports.
async function receiveOne(client, name, passphrase) {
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
  const { name, sender, receiver } = await wormhole()
  const data = randomBlob(3 * 128 * 1024 + 123)
  const progress = []
  const manifest = await send(sender, name, data, { sourceName: "data.bin", onProgress: (sent) => progress.push(sent) })
  assert.deepEqual(progress, [131072, 262144, 393216, 393339])

  const { manifest: received, blob, error } = await receiveOne(receiver, name)
  assert.ifError(error)
  assert.equal(received.id, manifest.id)
  assert.equal(received.source_name, "data.bin")
  await assertSameBytes(blob, data)
})

test("sends text without a source name", async () => {
  const { name, sender, receiver } = await wormhole()
  await send(sender, name, new Blob(["hej 👋\n"]))
  const { manifest, blob } = await receiveOne(receiver, name)
  assert.equal(manifest.source_name, undefined)
  assert.equal(await blob.text(), "hej 👋\n")
})

test("sends an empty file", async () => {
  const { name, sender, receiver } = await wormhole()
  await send(sender, name, new Blob([]), { sourceName: "empty" })
  const { blob } = await receiveOne(receiver, name)
  assert.equal(blob.size, 0)
})

test("encrypted transfer needs the passphrase and stays queued until it is given", async () => {
  const { name, sender, receiver } = await wormhole()
  const passphrase = generatePassphrase()
  const data = randomBlob(200_000)
  await send(sender, name, data, { sourceName: "secret.bin", passphrase })

  const missing = await receiveOne(receiver, name)
  assert.ok(missing.error instanceof PassphraseError, missing.error?.message)

  const wrong = await receiveOne(receiver, name, "wrong")
  assert.ok(wrong.error instanceof PassphraseError, wrong.error?.message)

  const { blob, error } = await receiveOne(receiver, name, passphrase)
  assert.ifError(error)
  await assertSameBytes(blob, data)
})

test("consecutive transfers arrive in order", async () => {
  const { name, sender, receiver: client } = await wormhole()
  await send(sender, name, new Blob(["one"]))
  await send(sender, name, new Blob(["two"]))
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

test("a wormhole has one sender and one receiver", async () => {
  const { name } = await wormhole()
  await assert.rejects(connect("send", name), RoleTakenError)
  await assert.rejects(connect("receive", name), RoleTakenError)
})

test("the sender can't consume and the receiver can't publish", async () => {
  const { name, sender, receiver } = await wormhole()
  const queue = await queueName(name)
  const senderChannel = await sender.channel()
  await declareQueue(senderChannel, queue)
  await assert.rejects(senderChannel.basicConsume(queue, {}, () => {}), refused)

  const receiverChannel = await receiver.channel()
  await receiverChannel.confirmSelect()
  await assert.rejects(receiverChannel.basicPublish("", queue, "spoof"), refused)
})

test("credentials reach only their own queue", async () => {
  const { sender } = await wormhole()
  const other = await queueName(generateName())
  await assert.rejects((await sender.channel()).queueDeclare(other, { durable: true }), refused)
  const channel = await sender.channel()
  await channel.confirmSelect()
  await assert.rejects(channel.basicPublish("", other, "spoof"), refused)
})

test("the page's own login can't use AMQP", async () => {
  const wsUrl = new URL("ws/amqp", url)
  wsUrl.protocol = wsUrl.protocol === "https:" ? "wss:" : "ws:"
  const client = new AMQPWebSocketClient({ url: wsUrl.href, vhost: "/", username: "mqhole", password: "mqhole" })
  await assert.rejects(client.connect())
})
