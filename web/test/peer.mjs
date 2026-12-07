// Node stand-in for the browser, for checking interoperability with the CLI:
//   node web/test/peer.mjs send <name> <file> [passphrase]
//   node web/test/peer.mjs receive <name> <file> [passphrase]
// MQHOLE_URL defaults to http://localhost/.
import { openAsBlob } from "node:fs"
import { basename } from "node:path"
import { writeFile } from "node:fs/promises"
import { Broker } from "../site/broker.js"
import { Receiver, queueName, send } from "../site/mqhole.js"

const [command, name, file, passphrase] = process.argv.slice(2)
if (!["send", "receive"].includes(command) || !name || !file) {
  console.error("usage: peer.mjs send|receive <name> <file> [passphrase]")
  process.exit(2)
}
const broker = new Broker(process.env.MQHOLE_URL ?? "http://localhost/")
const client = await broker.connect(command, await queueName(name))

if (command === "send") {
  const manifest = await send(client, name, await openAsBlob(file), { sourceName: basename(file), passphrase })
  console.log(`sent ${manifest.id} ${manifest.size} bytes`)
} else {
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
}
await client.close()
