// Two browsers, one sending and one receiving through the deployed page:
//   MQHOLE_URL=http://localhost/ node test/e2e.mjs
import assert from "node:assert/strict"
import { randomBytes } from "node:crypto"
import { readFile } from "node:fs/promises"
import { chromium } from "playwright"

const url = process.env.MQHOLE_URL ?? "http://localhost/"
const browser = await chromium.launch()
const timeout = 30_000

try {
  const sender = await (await browser.newContext()).newPage()
  const receiver = await (await browser.newContext({ acceptDownloads: true })).newPage()
  for (const page of [sender, receiver]) page.on("pageerror", (err) => console.error("page error:", err.message))

  await sender.goto(url)
  const link = await sender.inputValue("#share-link")
  assert.match(link, /#name=[a-z2-9-]{14}&passphrase=[\w-]{32}$/)

  // Receiver opens the link and starts listening; the sender sees it.
  await receiver.goto(link)
  await receiver.locator("#receive-status", { hasText: "Waiting for transfers" }).waitFor({ timeout })
  assert.equal(new URL(receiver.url()).hash, "", "secrets are removed from the address bar")
  await sender.locator("#peer", { hasText: "Receiver connected" }).waitFor({ timeout })

  // Encrypted file
  const payload = randomBytes(1_500_000)
  await sender.setInputFiles("#file", { name: "photo.jpg", mimeType: "image/jpeg", buffer: payload })
  await sender.click("#send-button")
  await sender.locator("#send-status", { hasText: "Sent photo.jpg" }).waitFor({ timeout })
  const download = receiver.waitForEvent("download", { timeout })
  await receiver.locator("#received a", { hasText: "Download" }).first().click()
  const file = await download
  assert.equal(file.suggestedFilename(), "photo.jpg")
  assert.deepEqual(await readFile(await file.path()), payload)

  // A wormhole has one receiver: someone else with the link is turned away.
  const intruder = await (await browser.newContext()).newPage()
  await intruder.goto(link)
  await intruder.locator("#receive-status", { hasText: "another receiver is using this wormhole" }).waitFor({ timeout })

  // Text message
  await sender.fill("#text", "hello från webben")
  await sender.click("#send-button")
  await receiver.locator("#received pre", { hasText: "hello från webben" }).waitFor({ timeout })

  // Without the passphrase the transfer waits in the queue until it is entered.
  const stranger = await (await browser.newContext()).newPage()
  await stranger.goto(url)
  const name = await stranger.inputValue("#send-name")
  await stranger.fill("#text", "for your eyes only")
  await stranger.click("#send-button")
  await stranger.locator("#send-status", { hasText: "Sent" }).waitFor({ timeout })
  await receiver.click("#receive-button") // stop
  await receiver.fill("#receive-name", name)
  await receiver.fill("#receive-passphrase", "")
  await receiver.click("#receive-button")
  await receiver.locator("#receive-status", { hasText: "enter the passphrase" }).waitFor({ timeout })
  await receiver.fill("#receive-passphrase", await stranger.inputValue("#passphrase"))
  await receiver.click("#receive-button")
  await receiver.locator("#received pre", { hasText: "for your eyes only" }).waitFor({ timeout })

  if (process.env.SCREENSHOTS) {
    await sender.screenshot({ path: `${process.env.SCREENSHOTS}/sender.png`, fullPage: true })
    await receiver.screenshot({ path: `${process.env.SCREENSHOTS}/receiver.png`, fullPage: true })
  }
  console.log("e2e ok")
} finally {
  await browser.close()
}
