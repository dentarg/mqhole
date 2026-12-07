// mqhole v1 wire protocol for browsers, compatible with the mqhole CLI
// (src/mqhole/{protocol,transfer,encryption}.cr).
//
// A transfer is a header message (JSON manifest), one message per chunk and an
// end message, all published to a durable queue named after the SHA-256 of the
// wormhole name. Encrypted chunks use AES-256-GCM with a PBKDF2-SHA256 key.

export const HEADER_TYPE = "mqhole.header.v1"
export const CHUNK_TYPE = "mqhole.chunk.v1"
export const END_TYPE = "mqhole.end.v1"
export const CHUNK_SIZE = 128 * 1024

const QUEUE_PREFIX = "mqhole.v1"
const CONFIRM_WINDOW = 32
const BLOB_FLUSH_BYTES = 8 * 1024 * 1024

const ALGORITHM = "aes-256-gcm"
const KDF = "pbkdf2-hmac-sha256"
const KDF_ITERATIONS = 210_000
const SALT_SIZE = 16
const NONCE_PREFIX_SIZE = 8
const NAME_ALPHABET = "abcdefghijkmnpqrstuvwxyz23456789"

const encoder = new TextEncoder()

export class TransferError extends Error {}

// Missing or wrong passphrase: the transfer is left in the queue for a retry.
export class PassphraseError extends TransferError {}

export async function queueName(name) {
  const digest = await crypto.subtle.digest("SHA-256", encoder.encode(name))
  return `${QUEUE_PREFIX}.${hex(new Uint8Array(digest))}`
}

// Same arguments as the CLI so that either side may create the queue first.
export function declareQueue(channel, queue) {
  return channel.queueDeclare(queue, { durable: true, autoDelete: false, exclusive: false })
}

// 60 bits, grouped for reading aloud: "k7fd-9xq2-mnb4".
export function generateName() {
  const chars = Array.from(randomBytes(12), (b) => NAME_ALPHABET[b % NAME_ALPHABET.length])
  return [0, 4, 8].map((i) => chars.slice(i, i + 4).join("")).join("-")
}

// Same shape as the CLI's passphrase: 24 random bytes, URL-safe base64.
export function generatePassphrase() {
  return base64(randomBytes(24)).replaceAll("+", "-").replaceAll("/", "_").replaceAll("=", "")
}

export async function send(client, name, data, { sourceName, passphrase, chunkSize = CHUNK_SIZE, onProgress } = {}) {
  const queue = await queueName(name)
  const encryption = passphrase ? generateMetadata() : undefined
  const manifest = {
    id: hex(randomBytes(16)),
    version: 1,
    source_name: sourceName ?? undefined,
    size: data.size,
    chunk_size: chunkSize,
    encryption,
  }
  const cipher = encryption && (await Cipher.create(passphrase, encryption))
  const channel = await client.channel()
  try {
    await channel.confirmSelect()
    await declareQueue(channel, queue)
    const publisher = new Publisher(channel, queue, manifest.id)

    await publisher.publish(HEADER_TYPE, "header", JSON.stringify(manifest))
    let sent = 0
    for (let index = 0; sent < data.size; index++) {
      const chunk = new Uint8Array(await data.slice(sent, sent + chunkSize).arrayBuffer())
      const body = cipher ? await cipher.encrypt(chunk, manifest, index) : chunk
      await publisher.publish(CHUNK_TYPE, `chunk:${index}`, body)
      sent += chunk.byteLength
      onProgress?.(sent, data.size)
    }
    await publisher.publish(END_TYPE, "end", null)
    await publisher.flush()
    return manifest
  } finally {
    if (!channel.closed) await channel.close()
  }
}

// Bounded window of outstanding publisher confirms, like the CLI's AMQPBroker.
class Publisher {
  #pending = []

  constructor(channel, queue, id) {
    this.channel = channel
    this.queue = queue
    this.id = id
  }

  async publish(type, suffix, body) {
    if (this.#pending.length >= CONFIRM_WINDOW) await this.#pending.shift()
    const properties = { type, correlationId: this.id, messageId: `${this.id}:${suffix}`, deliveryMode: 2 }
    const confirmed = this.channel.basicPublish("", this.queue, body, properties).catch((err) => {
      throw new TransferError(`broker rejected a published message: ${err.message}`)
    })
    confirmed.catch(() => {}) // awaited later; avoid unhandled rejection noise meanwhile
    this.#pending.push(confirmed)
  }

  async flush() {
    await Promise.all(this.#pending.splice(0))
  }
}

// Consumes transfers until stopped. Messages are acknowledged only after a
// whole transfer has been assembled, so a disconnect or a passphrase error
// leaves the transfer in the queue.
export class Receiver {
  #channel = null
  #transfer = null
  #discarding = null
  #queue = Promise.resolve()
  #stopped = false

  constructor(client, name, { passphrase, onStart, onProgress, onTransfer, onError } = {}) {
    Object.assign(this, { client, name, passphrase, onStart, onProgress, onTransfer, onError })
  }

  async start() {
    const queue = await queueName(this.name)
    this.#channel = await this.client.channel()
    await declareQueue(this.#channel, queue)
    await this.#channel.basicConsume(queue, { noAck: false }, (msg) => {
      this.#queue = this.#queue.then(() => this.#handle(msg))
    })
  }

  // Closing the channel requeues every unacknowledged message.
  async stop() {
    this.#stopped = true
    const channel = this.#channel
    if (channel && !channel.closed) await channel.close().catch(() => {})
  }

  async #handle(msg) {
    if (this.#stopped) return
    const { type, correlationId } = msg.properties
    try {
      if (this.#discarding && this.#discarding === correlationId) {
        await msg.reject(false)
        if (type === END_TYPE) this.#discarding = null
      } else if (type === HEADER_TYPE) {
        if (this.#transfer) await this.#abandon(msg.deliveryTag - 1, new TransferError("incomplete transfer"))
        await this.#begin(msg)
      } else if (!this.#transfer) {
        await msg.reject(false) // stray message from an abandoned transfer
      } else if (correlationId !== this.#transfer.manifest.id) {
        throw new TransferError("transfer id mismatch")
      } else if (type === CHUNK_TYPE) {
        await this.#chunk(this.#transfer, msg)
      } else if (type === END_TYPE) {
        await this.#finish(this.#transfer, msg)
      } else {
        throw new TransferError(`unexpected message type ${JSON.stringify(type)}`)
      }
    } catch (err) {
      if (err instanceof PassphraseError) {
        await this.stop()
        this.onError?.(err, this.#transfer?.manifest)
      } else if (!this.#channel.closed) {
        await this.#abandon(msg.deliveryTag, err, type !== END_TYPE)
      }
    }
  }

  async #begin(msg) {
    const manifest = parseManifest(msg.body)
    this.#transfer = { manifest, cipher: null, blobs: [], parts: [], partBytes: 0, bytes: 0, index: 0 }
    if (manifest.encryption) {
      if (!this.passphrase) throw new PassphraseError("transfer is encrypted; enter the passphrase")
      this.#transfer.cipher = await Cipher.create(this.passphrase, manifest.encryption)
    }
    this.onStart?.(manifest)
  }

  async #chunk(transfer, msg) {
    const body = msg.body ?? new Uint8Array(0)
    const chunk = transfer.cipher ? await transfer.cipher.decrypt(body, transfer.manifest, transfer.index) : body
    transfer.parts.push(chunk)
    transfer.partBytes += chunk.byteLength
    if (transfer.partBytes >= BLOB_FLUSH_BYTES) {
      // Let the browser move received data out of the JS heap.
      transfer.blobs.push(new Blob(transfer.parts))
      transfer.parts = []
      transfer.partBytes = 0
    }
    transfer.bytes += chunk.byteLength
    transfer.index++
    this.onProgress?.(transfer.manifest, transfer.bytes)
  }

  async #finish(transfer, msg) {
    const { manifest, bytes } = transfer
    if (manifest.size != null && manifest.size !== bytes) {
      throw new TransferError(`expected ${manifest.size} bytes, received ${bytes}`)
    }
    const blob = new Blob([...transfer.blobs, ...transfer.parts])
    await this.#channel.basicAck(msg.deliveryTag, true)
    this.#transfer = null
    this.onTransfer?.(manifest, blob)
  }

  // Drop the current transfer: reject everything up to deliveryTag and, if
  // its end has not arrived yet, the rest of it as it arrives.
  async #abandon(deliveryTag, err, discardRest = false) {
    const manifest = this.#transfer?.manifest
    if (deliveryTag > 0) await this.#channel.basicNack(deliveryTag, false, true)
    if (manifest && discardRest) this.#discarding = manifest.id
    this.#transfer = null
    this.onError?.(err, manifest)
  }
}

function parseManifest(body) {
  let manifest
  try {
    manifest = JSON.parse(new TextDecoder().decode(body ?? new Uint8Array(0)))
  } catch {
    throw new TransferError("invalid transfer header")
  }
  if (typeof manifest?.id !== "string" || manifest.version !== 1 || !(manifest.chunk_size > 0)) {
    throw new TransferError("unsupported transfer header")
  }
  return manifest
}

function generateMetadata() {
  return {
    version: 1,
    algorithm: ALGORITHM,
    kdf: KDF,
    salt: base64(randomBytes(SALT_SIZE)),
    iterations: KDF_ITERATIONS,
    nonce_prefix: base64(randomBytes(NONCE_PREFIX_SIZE)),
  }
}

class Cipher {
  static async create(passphrase, metadata) {
    const salt = fromBase64(metadata.salt)
    const noncePrefix = fromBase64(metadata.nonce_prefix)
    if (metadata.version !== 1 || metadata.algorithm !== ALGORITHM || metadata.kdf !== KDF) {
      throw new TransferError("unsupported encryption metadata")
    }
    if (salt.length !== SALT_SIZE || noncePrefix.length !== NONCE_PREFIX_SIZE || !(metadata.iterations > 0)) {
      throw new TransferError("invalid encryption metadata")
    }
    const material = await crypto.subtle.importKey("raw", encoder.encode(passphrase), "PBKDF2", false, ["deriveKey"])
    const key = await crypto.subtle.deriveKey(
      { name: "PBKDF2", hash: "SHA-256", salt, iterations: metadata.iterations },
      material,
      { name: "AES-GCM", length: 256 },
      false,
      ["encrypt", "decrypt"],
    )
    return new Cipher(key, noncePrefix)
  }

  constructor(key, noncePrefix) {
    this.key = key
    this.noncePrefix = noncePrefix
  }

  // WebCrypto's AES-GCM output is ciphertext || 16-byte tag, as in the CLI.
  async encrypt(chunk, manifest, index) {
    return new Uint8Array(await crypto.subtle.encrypt(this.#params(manifest, index), this.key, chunk))
  }

  async decrypt(payload, manifest, index) {
    try {
      return new Uint8Array(await crypto.subtle.decrypt(this.#params(manifest, index), this.key, payload))
    } catch {
      throw new PassphraseError("could not decrypt transfer; check the passphrase")
    }
  }

  #params(manifest, index) {
    const iv = new Uint8Array(12)
    iv.set(this.noncePrefix)
    new DataView(iv.buffer).setUint32(8, index)
    return { name: "AES-GCM", iv, additionalData: aad(manifest, index), tagLength: 128 }
  }
}

// Byte-for-byte the JSON the CLI authenticates (fixed key order, nulls kept).
function aad(manifest, index) {
  return encoder.encode(
    JSON.stringify({
      id: manifest.id,
      version: manifest.version,
      source_name: manifest.source_name ?? null,
      size: manifest.size ?? null,
      chunk_size: manifest.chunk_size,
      chunk_index: index,
    }),
  )
}

function randomBytes(size) {
  return crypto.getRandomValues(new Uint8Array(size))
}

function hex(bytes) {
  return Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("")
}

function base64(bytes) {
  return btoa(String.fromCharCode(...bytes))
}

function fromBase64(text) {
  try {
    return Uint8Array.from(atob(text.replaceAll("-", "+").replaceAll("_", "/")), (c) => c.charCodeAt(0))
  } catch {
    throw new TransferError("invalid encryption metadata")
  }
}
