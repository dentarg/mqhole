// Connections to LavinMQ with credentials from its grants. The page's own
// login is public and may do nothing but request credentials: for one role
// (send or receive) on one queue, at most one holder each, expiring after an
// hour. See deploy/lavinmq/definitions.json.
import { AMQPWebSocketClient } from "./vendor/amqp-websocket-client.mjs"

const VHOST = "/"
const LOGIN = { username: "mqhole", password: "mqhole" }
const GRANTS = { send: "mqhole-send", receive: "mqhole-receive" }

export class BrokerError extends Error {}

// Someone else holds this role on the queue.
export class RoleTakenError extends BrokerError {}

export class Broker {
  #url
  #storage

  // storage keeps credentials across page reloads, e.g. sessionStorage.
  constructor(url, { storage } = {}) {
    this.#url = new URL(url)
    this.#storage = storage
  }

  // Credentials are reused while the broker accepts them; new ones can only be
  // had once nobody holds the role, e.g. after they expire.
  async connect(role, queue) {
    const stored = this.#stored(role, queue)
    if (stored) {
      try {
        return await this.#open(stored, role)
      } catch (err) {
        if (!isLoginRefused(err)) throw err
        this.#forget(role, queue)
      }
    }
    return this.#open(await this.#request(role, queue), role)
  }

  async #open({ username, password }, role) {
    const url = new URL("ws/amqp", this.#url)
    url.protocol = url.protocol === "https:" ? "wss:" : "ws:"
    const client = new AMQPWebSocketClient({
      url: url.href,
      vhost: VHOST,
      username,
      password,
      name: `mqhole-web ${role}`,
      heartbeat: 30,
    })
    await client.connect()
    return client
  }

  async #request(role, queue) {
    const url = new URL(`api/grants/${encodeURIComponent(VHOST)}/${GRANTS[role]}`, this.#url)
    const response = await fetch(url, {
      method: "POST",
      headers: {
        Authorization: `Basic ${btoa(`${LOGIN.username}:${LOGIN.password}`)}`,
        "Content-Type": "application/json",
      },
      body: JSON.stringify({ resource: queue }),
    })
    if (response.status === 409) throw new RoleTakenError(`another ${role === "send" ? "sender" : "receiver"} is using this wormhole`)
    if (response.status === 429) throw new BrokerError(tooManyRequests(response.headers.get("Retry-After")))
    if (!response.ok) throw new BrokerError(`could not get broker credentials (HTTP ${response.status})`)
    const credentials = await response.json()
    this.#storage?.setItem(key(role, queue), JSON.stringify(credentials))
    return credentials
  }

  #stored(role, queue) {
    const value = this.#storage?.getItem(key(role, queue))
    return value ? JSON.parse(value) : null
  }

  #forget(role, queue) {
    this.#storage?.removeItem(key(role, queue))
  }
}

function key(role, queue) {
  return `mqhole.credentials.${role}.${queue}`
}

// Retry-After is sent when this client made too many requests, and absent
// when the broker has handed out all the credentials it may
function tooManyRequests(retryAfter) {
  return retryAfter ? `too many requests, try again in ${retryAfter} seconds` : "the broker is busy, try again later"
}

function isLoginRefused(err) {
  return /ACCESS_REFUSED|403/.test(err?.message ?? "")
}
