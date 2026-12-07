import { Broker, RoleTakenError } from "./broker.js"
import { PassphraseError, Receiver, declareQueue, generateName, generatePassphrase, queueName, send } from "./mqhole.js"

const TEXT_PREVIEW_LIMIT = 1024 * 1024
const $ = (id) => document.getElementById(id)
const broker = new Broker(location.origin, { storage: sessionStorage })

// The AMQP connection of one role, for the queue of its wormhole name. Opened
// on demand, and again after a failure or when the name changes.
class Link {
  #connecting = null
  #queue = null

  constructor(role, { onLost } = {}) {
    this.role = role
    this.onLost = onLost
  }

  client(queue) {
    if (queue !== this.#queue) this.close()
    this.#queue = queue
    if (this.#connecting) return this.#connecting
    setStatus($("connection"), "idle", "connecting")
    const connecting = broker.connect(this.role, queue).then(
      (client) => {
        client.onerror = (err) => {
          if (this.#connecting !== connecting) return
          this.#connecting = null
          setStatus($("connection"), "error", "disconnected")
          this.onLost?.(err)
        }
        setStatus($("connection"), "open", "connected")
        return client
      },
      (err) => {
        if (this.#connecting === connecting) this.#connecting = null
        if (err instanceof RoleTakenError) setStatus($("connection"), "idle", "offline")
        else setStatus($("connection"), "error", "cannot reach broker")
        throw err
      },
    )
    this.#connecting = connecting
    return connecting
  }

  close() {
    const connecting = this.#connecting
    this.#connecting = null
    this.#queue = null
    connecting?.then((client) => client.close()).catch(() => {})
  }
}

// --- Tabs -------------------------------------------------------------------

function showTab(name) {
  for (const tab of ["send", "receive"]) {
    $(tab).hidden = tab !== name
    $(`tab-${tab}`).setAttribute("aria-selected", tab === name)
  }
  if (name === "send") checkPeer()
}
$("tab-send").onclick = () => showTab("send")
$("tab-receive").onclick = () => showTab("receive")

// --- Send -------------------------------------------------------------------

const passphrase = generatePassphrase()
let file = null

$("passphrase").value = passphrase
$("send-name").value = generateName()
updateShareLink()

$("new-name").onclick = () => {
  $("send-name").value = generateName()
  updateShareLink()
  checkPeer()
}
$("send-name").oninput = updateShareLink
$("send-name").onchange = checkPeer
$("encrypt").onchange = () => {
  $("secret").hidden = !$("encrypt").checked
  updateShareLink()
}

function updateShareLink() {
  const params = new URLSearchParams({ name: $("send-name").value.trim() })
  if ($("encrypt").checked) params.set("passphrase", passphrase)
  $("share-link").value = `${location.origin}${location.pathname}#${params}`
}

const drop = $("drop")
$("file").onchange = () => chooseFile($("file").files[0])
drop.ondragover = (event) => {
  event.preventDefault()
  drop.classList.add("over")
}
drop.ondragleave = () => drop.classList.remove("over")
drop.ondrop = (event) => {
  event.preventDefault()
  drop.classList.remove("over")
  chooseFile(event.dataTransfer.files[0])
}
$("text").oninput = () => $("text").value && chooseFile(null)

function chooseFile(chosen) {
  file = chosen ?? null
  if (file) $("text").value = ""
  else $("file").value = ""
  drop.classList.toggle("chosen", Boolean(file))
  $("drop-label").textContent = file
    ? `${file.name} (${formatBytes(file.size)})`
    : "Drop a file here or click to choose"
}

$("send-button").onclick = async () => {
  const name = $("send-name").value.trim()
  const text = $("text").value
  const data = file ?? (text ? new Blob([text]) : null)
  const status = $("send-status")
  if (!name) return setStatus(status, "error", "Enter a wormhole name.")
  if (!data) return setStatus(status, "error", "Choose a file or type a message.")

  const label = file ? file.name : "message"
  const progress = $("send-progress")
  $("send-button").disabled = true
  progress.hidden = false
  progress.value = 0
  try {
    const client = await sending.client(await queueName(name))
    await send(client, name, data, {
      sourceName: file?.name,
      passphrase: $("encrypt").checked ? passphrase : undefined,
      onProgress(sent, total) {
        progress.value = total ? sent / total : 1
        setStatus(status, "", `Sending ${label}… ${formatBytes(sent)} of ${formatBytes(total)}`)
      },
    })
    setStatus(status, "ok", `Sent ${label} (${formatBytes(data.size)}).`)
    chooseFile(null)
    $("text").value = ""
  } catch (err) {
    setStatus(status, "error", `Send failed: ${describeError(err)}`)
  } finally {
    $("send-button").disabled = false
    progress.hidden = true
  }
}

const sending = new Link("send")

// Consumers on the queue mean a receiver is listening.
const peerChannels = new WeakMap()
let peerCheck = null

async function checkPeer() {
  const name = $("send-name").value.trim()
  if (!name || $("send").hidden || peerCheck) return
  peerCheck = (async () => {
    try {
      const queue = await queueName(name)
      const client = await sending.client(queue)
      let channel = peerChannels.get(client)
      if (!channel || channel.closed) peerChannels.set(client, (channel = await client.channel()))
      const { consumerCount } = await declareQueue(channel, queue)
      if (name !== $("send-name").value.trim()) return
      if (consumerCount > 0) setStatus($("peer"), "ok", "Receiver connected.")
      else setStatus($("peer"), "", "No receiver yet. Share the link below; transfers wait in the queue for up to an hour.")
    } catch (err) {
      if (err instanceof RoleTakenError) setStatus($("peer"), "error", "Another sender is using this wormhole name. Press New for another.")
      else setStatus($("peer"), "error", "Not connected to the broker.")
    } finally {
      peerCheck = null
    }
  })()
}
setInterval(checkPeer, 3000)

// --- Receive ----------------------------------------------------------------

// A dropped connection requeues the in-flight transfer; resume listening.
const receiving = new Link("receive", {
  onLost() {
    if (!wantReceive) return
    receiver = null
    $("receive-progress").hidden = true
    setStatus($("receive-status"), "error", "Connection lost, reconnecting…")
    setTimeout(() => wantReceive && startReceiving(true), 2000)
  },
})
let receiver = null
let wantReceive = false

$("receive-button").onclick = () => (wantReceive ? stopReceiving() : startReceiving())

async function startReceiving(reconnect = false) {
  const name = $("receive-name").value.trim()
  const status = $("receive-status")
  if (!name) return setStatus(status, "error", "Enter the sender's wormhole name.")

  wantReceive = true
  $("receive-button").textContent = "Stop"
  setStatus(status, "", "Connecting…")
  try {
    const client = await receiving.client(await queueName(name))
    receiver = new Receiver(client, name, {
      passphrase: $("receive-passphrase").value.trim() || undefined,
      onStart: (manifest) => {
        $("receive-progress").hidden = false
        $("receive-progress").value = 0
        setStatus(status, "", `Receiving ${describe(manifest)}…`)
      },
      onProgress: (manifest, bytes) => {
        if (manifest.size) $("receive-progress").value = bytes / manifest.size
        setStatus(status, "", `Receiving ${describe(manifest)}… ${formatBytes(bytes)}`)
      },
      onTransfer: (manifest, blob) => {
        $("receive-progress").hidden = true
        addReceived(manifest, blob)
        setStatus(status, "ok", `Received ${describe(manifest)}. Waiting for more…`)
      },
      onError: (err) => {
        $("receive-progress").hidden = true
        if (err instanceof PassphraseError) {
          stopReceiving()
          setStatus(status, "error", `${capitalize(err.message)}, then press Receive. The transfer is still queued.`)
          $("receive-passphrase").focus()
        } else {
          setStatus(status, "error", `Transfer dropped: ${err.message}`)
        }
      },
    })
    await receiver.start()
    setStatus(status, "", `Waiting for transfers to ${name}…`)
  } catch (err) {
    if (reconnect && wantReceive && !(err instanceof RoleTakenError)) {
      setTimeout(() => wantReceive && startReceiving(true), 5000)
      return
    }
    stopReceiving()
    setStatus(status, "error", `Could not start receiving: ${describeError(err)}`)
  }
}

function stopReceiving() {
  wantReceive = false
  receiver?.stop()
  receiver = null
  $("receive-button").textContent = "Receive"
  $("receive-progress").hidden = true
  setStatus($("receive-status"), "", "")
}

async function addReceived(manifest, blob) {
  const item = document.createElement("li")
  const meta = document.createElement("div")
  const title = document.createElement("strong")
  const details = document.createElement("span")
  meta.className = "meta"
  title.textContent = manifest.source_name ? baseName(manifest.source_name) : "Message"
  details.textContent = `${formatBytes(blob.size)} · ${new Date().toLocaleTimeString()}`
  meta.append(title, details)
  item.append(meta)

  const text = manifest.source_name || blob.size > TEXT_PREVIEW_LIMIT ? null : await decodeText(blob)
  if (text !== null) {
    const pre = document.createElement("pre")
    const copy = document.createElement("button")
    pre.textContent = text
    copy.textContent = "Copy"
    copy.onclick = () => copyText(copy, text)
    item.append(pre, copy)
  } else {
    const link = document.createElement("a")
    link.href = URL.createObjectURL(blob)
    link.download = manifest.source_name ? baseName(manifest.source_name) : `mqhole-${manifest.id.slice(0, 8)}.bin`
    link.textContent = "Download"
    item.append(link)
  }
  $("received").prepend(item)
}

// --- Helpers ----------------------------------------------------------------

for (const button of document.querySelectorAll("[data-copy]")) {
  button.onclick = () => copyText(button, $(button.dataset.copy).value)
}

async function copyText(button, text) {
  await navigator.clipboard.writeText(text)
  const label = button.textContent
  button.textContent = "Copied"
  setTimeout(() => (button.textContent = label), 1200)
}

function setStatus(element, state, text) {
  element.dataset.state = state
  element.textContent = text
}

async function decodeText(blob) {
  try {
    return new TextDecoder("utf-8", { fatal: true }).decode(await blob.arrayBuffer())
  } catch {
    return null
  }
}

function describe(manifest) {
  const name = manifest.source_name ? baseName(manifest.source_name) : "message"
  return manifest.size == null ? name : `${name} (${formatBytes(manifest.size)})`
}

function baseName(path) {
  return path.split(/[\\/]/).pop() || "download"
}

function describeError(err) {
  return err instanceof RoleTakenError ? `${err.message}. Each wormhole has one sender and one receiver.` : err.message
}

function capitalize(text) {
  return text.charAt(0).toUpperCase() + text.slice(1)
}

function formatBytes(bytes) {
  const units = ["B", "kB", "MB", "GB", "TB"]
  let value = bytes
  let unit = 0
  while (value >= 1000 && unit < units.length - 1) {
    value /= 1000
    unit++
  }
  return unit ? `${value.toFixed(1)} ${units[unit]}` : `${value} B`
}

// A receive link: #name=…&passphrase=…
const linked = new URLSearchParams(location.hash.slice(1))
if (linked.get("name")) {
  $("receive-name").value = linked.get("name")
  $("receive-passphrase").value = linked.get("passphrase") ?? ""
  history.replaceState(null, "", location.pathname + location.search)
  showTab("receive")
  startReceiving()
} else {
  checkPeer()
}
