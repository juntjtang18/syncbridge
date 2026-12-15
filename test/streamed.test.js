import { createReadStream } from "node:fs"
import { readFile, writeFile } from "node:fs/promises"
import path from "node:path"
import assert from "node:assert/strict"
import test from "node:test"
import { randomId, sha256 } from "../src/contracts.js"
import { createClientStorage } from "../src/client-storage.js"
import { createFetchTransport } from "../src/fetch-transport.js"
import { nodeFs } from "../src/node-fs.js"
import { createSyncServer } from "../src/node.js"
import { createClient } from "../src/sync-client.js"
import { listen } from "../testing/listen.js"
import { hostFiles, startClient, startServer, subject, tempDir, uploadsLeft } from "./helpers.js"

// 0.4.0: large files go by path or stream, so neither side holds one whole in memory.

const video = (id, file) => ({ data: id, attachments: [{ id: `${id}.mov`, path: file, contentType: "video/quicktime" }] })

// A client on nodeFs that counts whole-file reads and part reads.
async function pathClient(t, root, url, { partSize, readAttachment, beforeRange = async () => {} }) {
  const reads = { whole: 0, ranges: [] }
  const fs = {
    ...nodeFs,
    read: (file) => { if (!file.includes(path.join(root, "a"))) reads.whole += 1; return nodeFs.read(file) },
    readRange: async (file, offset, length) => { reads.ranges.push([offset, length]); await beforeRange(file, offset); return nodeFs.readRange(file, offset, length) },
  }
  const client = createClient({ storage: createClientStorage(fs, path.join(root, "a"), randomId), transport: createFetchTransport({ url }), sha256, randomId, partSize })
  await client.init(subject, async () => {}, { readAttachment })
  return { client, reads }
}

test("a file given by path goes up a part at a time, is never read whole, and its size is asked without a read", async (t) => {
  const root = await tempDir(t)
  const asked = []
  const { server, url, host, applied } = await startServer(t, root, { room: async (bytes) => { asked.push(bytes); return true } })
  const file = path.join(root, "v.mov")
  await writeFile(file, "0123456789")
  const { client, reads } = await pathClient(t, root, url, { partSize: 4, readAttachment: (manifest) => ({ path: manifest.path }) })
  await client.appendChanges(video("clip", file))
  assert.deepEqual(await client.sync(), { status: "succeed" })
  await server.whenIdle()
  assert.deepEqual(applied, ["clip"])
  assert.equal(host.files.get("server/clip.mov").toString(), "0123456789")
  // The client asks before uploading; the server checks again when the change comes.
  assert.ok(asked.length > 0 && asked.every((bytes) => bytes === 10), String(asked))
  assert.equal(reads.whole, 0)
  assert.deepEqual(reads.ranges, [[0, 4], [4, 4], [8, 4]])
  assert.deepEqual(await uploadsLeft(root), [])
})

test("a file given by path no larger than a part goes up whole", async (t) => {
  const root = await tempDir(t)
  const { server, url, host } = await startServer(t, root)
  const file = path.join(root, "p.jpg")
  await writeFile(file, "1234")
  const { client, reads } = await pathClient(t, root, url, { partSize: 4, readAttachment: (manifest) => ({ path: manifest.path }) })
  await client.appendChanges(video("photo", file))
  assert.deepEqual(await client.sync(), { status: "succeed" })
  await server.whenIdle()
  assert.equal(host.files.get("server/photo.mov").toString(), "1234")
  assert.deepEqual(reads.ranges, [[0, 4]])
})

test("a file cut short while its parts go up is not taken, and goes up whole next time", async (t) => {
  const root = await tempDir(t)
  const { server, url, host } = await startServer(t, root)
  const file = path.join(root, "v.mov")
  await writeFile(file, "0123456789")
  let cut = true
  const { client } = await pathClient(t, root, url, { partSize: 4, readAttachment: (manifest) => ({ path: manifest.path }),
    // The file is cut short after its first part went up.
    beforeRange: async (name, offset) => { if (cut && offset === 4) { cut = false; await writeFile(name, "0123") } } })
  await client.appendChanges(video("clip", file))
  await assert.rejects(client.sync(), /changed while it was sent/)
  assert.deepEqual(await client.sync(), { status: "succeed" })
  await server.whenIdle()
  assert.equal(host.files.get("server/clip.mov").toString(), "0123")
})

test("readAttachment that gives neither bytes, a path nor null stops the sync", async (t) => {
  const root = await tempDir(t)
  const { url } = await startServer(t, root)
  const { client } = await pathClient(t, root, url, { partSize: 4, readAttachment: () => "v.mov" })
  await client.appendChanges(video("clip", "v.mov"))
  await assert.rejects(client.sync(), /readAttachment must give bytes, \{ path \} or null/)
})

test("the server's apply gets the upload's file, and may stream it rather than read it", async (t) => {
  const root = await tempDir(t)
  const stored = path.join(root, "stored.mov")
  const seen = []
  const { server, url } = await startServer(t, root, { apply: async (entry, attachments) => {
    for (const manifest of entry.package.attachments) {
      const attachment = attachments.get(manifest.id)
      seen.push(typeof attachment.file)
      await writeFile(stored, createReadStream(attachment.file))
    }
  } })
  const a = await startClient(root, "a", url, hostFiles({ "v.mov": "0123456789" }), { partSize: 4 })
  await a.client.appendChanges(video("clip", "v.mov"))
  await a.client.sync()
  await server.whenIdle()
  assert.deepEqual(seen, ["string"])
  assert.equal(await readFile(stored, "utf8"), "0123456789")
  assert.deepEqual(await uploadsLeft(root), [])
})

// A server whose stored copies are read back through `serve(manifest)`, and whose apply keeps each one.
async function streamingServer(t, root, serve) {
  const kept = new Map()
  const server = createSyncServer({ dataDir: path.join(root, "server"), currentSubject: () => subject })
  t.after(() => server.close())
  const { url } = await listen(server, t)
  server.init(subject, async (entry, attachments) => {
    const moved = []
    for (const manifest of entry.package.attachments) {
      kept.set(manifest.id, Buffer.from(await attachments.get(manifest.id).read()))
      moved.push({ id: manifest.id, path: `kept/${manifest.id}` })
    }
    return { attachments: moved }
  }, { readAttachment: (manifest) => serve(manifest, kept) })
  return { server, url }
}

async function* chunks(bytes, size = 3) {
  for (let at = 0; at < bytes.length; at += size) yield bytes.subarray(at, at + size)
}

test("a stored copy the host gives as a stream downloads whole, sent as it is read", async (t) => {
  const root = await tempDir(t)
  const { server, url } = await streamingServer(t, root, (manifest, kept) => chunks(kept.get(manifest.id)))
  const a = await startClient(root, "a", url, hostFiles({ "v.mov": "0123456789" }))
  const b = await startClient(root, "b", url, hostFiles())
  await a.client.appendChanges(video("clip", "v.mov"))
  await a.client.sync()
  await server.whenIdle()
  assert.deepEqual(await b.client.sync(), { status: "succeed" })
  assert.deepEqual(b.applied, [{ data: "clip", own: false, bytes: ["0123456789"] }])
})

test("a stream shorter than the logged size breaks the download; nothing applies until it comes whole", async (t) => {
  const root = await tempDir(t)
  let short = true
  const { server, url } = await streamingServer(t, root, (manifest, kept) => {
    const bytes = kept.get(manifest.id)
    return chunks(short ? bytes.subarray(0, 6) : bytes)
  })
  const a = await startClient(root, "a", url, hostFiles({ "v.mov": "0123456789" }))
  const b = await startClient(root, "b", url, hostFiles())
  await a.client.appendChanges(video("clip", "v.mov"))
  await a.client.sync()
  await server.whenIdle()
  const first = await b.client.sync().catch((error) => ({ status: "threw", error }))
  assert.notEqual(first.status, "succeed")
  assert.deepEqual(b.applied, [])
  short = false
  assert.deepEqual(await b.client.sync(), { status: "succeed" })
  assert.deepEqual(b.applied, [{ data: "clip", own: false, bytes: ["0123456789"] }])
})

test("a stream longer than the logged size breaks the download too", async (t) => {
  const root = await tempDir(t)
  const { server, url } = await streamingServer(t, root, (manifest, kept) => chunks(Buffer.concat([kept.get(manifest.id), Buffer.from("extra")])))
  const a = await startClient(root, "a", url, hostFiles({ "v.mov": "0123456789" }))
  const b = await startClient(root, "b", url, hostFiles())
  await a.client.appendChanges(video("clip", "v.mov"))
  await a.client.sync()
  await server.whenIdle()
  const first = await b.client.sync().catch((error) => ({ status: "threw", error }))
  assert.notEqual(first.status, "succeed")
  assert.deepEqual(b.applied, [])
})
