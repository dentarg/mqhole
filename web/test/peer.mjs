// Node stand-in for the browser, for checking interoperability with the CLI:
//   node web/test/peer.mjs send <name> <file> [passphrase]
//   node web/test/peer.mjs receive <name> <file> [passphrase]
// MQHOLE_WS_URL defaults to ws://localhost/ws/amqp.
import { openAsBlob } from "node:fs"
import { basename } from "node:path"
import { writeFile } from "node:fs/promises"
import { AMQPWebSocketClient } from "../site/vendor/amqp-websocket-client.mjs"
import { Receiver, send } from "../site/mqhole.js"

const [command, name, file, passphrase] = process.argv.slice(2)
const url = process.env.MQHOLE_WS_URL ?? "ws://localhost/ws/amqp"
const client = new AMQPWebSocketClient({ url, vhost: "/", username: "mqhole", password: "mqhole" })
await client.connect()

if (command === "send") {
  const manifest = await send(client, name, await openAsBlob(file), { sourceName: basename(file), passphrase })
  console.log(`sent ${manifest.id} ${manifest.size} bytes`)
} else if (command === "receive") {
  await new Promise((resolve, reject) => {
    const receiver = new Receiver(client, name, {
      passphrase,
      onTransfer: async (manifest, blob) => {
        await writeFile(file, new Uint8Array(await blob.arrayBuffer()))
        console.log(`received ${manifest.id} ${blob.size} bytes source_name=${JSON.stringify(manifest.source_name)}`)
        await receiver.stop()
        resolve()
      },
      onError: reject,
    })
    receiver.start().catch(reject)
  })
} else {
  console.error("usage: peer.mjs send|receive <name> <file> [passphrase]")
  process.exitCode = 2
}
await client.close()
