import assert from "node:assert/strict"
import path from "node:path"
import test from "node:test"
import { createClientStorage } from "../src/client-storage.js"
import { randomId, sha256 } from "../src/contracts.js"
import { createFetchTransport } from "../src/fetch-transport.js"
import { nodeFs } from "../src/node-fs.js"
import { createClient } from "../src/sync-client.js"
import { hostFiles, startClient, startServer, subject, tempDir } from "./helpers.js"

// A sending client whose log events are kept, reading files through `readAttachment`.
async function sender(root, url, readAttachment) {
  const events = []
  const client = createClient({
    storage: createClientStorage(nodeFs, path.join(root, "a"), randomId),
    transport: createFetchTransport({ url }),
    sha256,
    randomId,
    log: { write: (event) => events.push(event) },
  })
  await client.init(subject, async () => {}, { readAttachment })
  return { client, events }
}

test("a file this install no longer has is passed over when sending: the change goes without it", async (t) => {
  const root = await tempDir(t)
  const files = hostFiles({ "a.jpg": "photo a", "b.jpg": "photo b", "c.jpg": "photo c" })
  const { server, url, applied } = await startServer(t, root)
  const { client, events } = await sender(root, url, files.readAttachment)
  await client.appendChanges({ data: "two", attachments: [{ id: "a", path: "a.jpg" }, { id: "b", path: "b.jpg" }] })
  await client.appendChanges({ data: "later", attachments: [{ id: "c", path: "c.jpg" }] })
  // Deleted after it was queued: the change is already in the outbox.
  files.files.delete("a.jpg")

  assert.deepEqual(await client.sync(), { status: "succeed" })
  await server.whenIdle()
  assert.deepEqual(applied, ["two", "later"])
  assert.deepEqual(await client.failedEntries(), [])
  const missing = events.filter((event) => event.step === "missing")
  assert.equal(missing.length, 1)
  assert.deepEqual(missing[0].detail, { attachmentId: "a", sending: true })

  // Another install receives the change with the file that was there.
  const b = await startClient(root, "b", url, hostFiles())
  await b.client.sync()
  assert.deepEqual(b.applied.map(({ data, bytes }) => ({ data, bytes })), [
    { data: "two", bytes: ["photo b"] },
    { data: "later", bytes: ["photo c"] },
  ])
})

test("a change whose only file is gone is still sent, with no attachments", async (t) => {
  const root = await tempDir(t)
  const files = hostFiles({ "a.jpg": "photo a" })
  const { server, url, applied } = await startServer(t, root)
  const { client } = await sender(root, url, files.readAttachment)
  await client.appendChanges({ data: "alone", attachments: [{ id: "a", path: "a.jpg" }] })
  files.files.delete("a.jpg")
  assert.deepEqual(await client.sync(), { status: "succeed" })
  await server.whenIdle()
  assert.deepEqual(applied, ["alone"])
})

test("a read that throws still stops the sync; the change stays queued and goes whole next time", async (t) => {
  const root = await tempDir(t)
  const files = hostFiles({ "a.jpg": "photo a" })
  let broken = true
  const { server, url, applied } = await startServer(t, root)
  const { client, events } = await sender(root, url, (manifest) => {
    if (broken) throw new Error("disk busy")
    return files.readAttachment(manifest)
  })
  await client.appendChanges({ data: "one", attachments: [{ id: "a", path: "a.jpg" }] })
  await assert.rejects(client.sync(), /disk busy/)
  assert.equal(events.some((event) => event.step === "missing"), false)
  assert.deepEqual(applied, [])

  broken = false
  assert.deepEqual(await client.sync(), { status: "succeed" })
  await server.whenIdle()
  assert.deepEqual(applied, ["one"])
  const b = await startClient(root, "b", url, hostFiles())
  await b.client.sync()
  assert.deepEqual(b.applied[0].bytes, ["photo a"])
})
