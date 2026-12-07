import assert from "node:assert/strict"
import { createHash, randomBytes } from "node:crypto"
import { readdir, readFile, rename } from "node:fs/promises"
import http from "node:http"
import path from "node:path"
import test from "node:test"
import { createClientStorage } from "../src/client-storage.js"
import { randomId, sha256 } from "../src/contracts.js"
import { createFetchTransport } from "../src/fetch-transport.js"
import { nodeFs } from "../src/node-fs.js"
import { sha256Chunks } from "../src/sha256-chunks.js"
import { createClient } from "../src/sync-client.js"
import { hostFiles, startClient, startServer, subject, tempDir } from "./helpers.js"

const downloadsOf = (root, name) => readdir(path.join(root, name, encodeURIComponent(subject), "downloads")).catch(() => [])

async function sendPhotos(t, root, count) {
  const names = Array.from({ length: count }, (_, index) => `p${index}.jpg`)
  const files = hostFiles(Object.fromEntries(names.map((name) => [name, `photo ${name}`])))
  const started = await startServer(t, root)
  const a = await startClient(root, "a", started.url, files)
  for (const name of names) await a.client.appendChanges({ data: { object: "photo", file: name, projectId: "P1" }, attachments: [{ id: name, path: name }] })
  await a.client.sync()
  await started.server.whenIdle()
  return { ...started, files, a }
}

// A client with its own apply, so a test can look at the attachment it is given.
async function phone(root, name, url, apply, wrap = (transport) => transport) {
  const client = createClient({ storage: createClientStorage(nodeFs, path.join(root, name), randomId), transport: wrap(createFetchTransport({ url })), sha256, randomId })
  await client.init(subject, apply)
  return client
}

test("sha256Chunks agrees with the native hash, however the bytes are cut", () => {
  for (const size of [0, 1, 55, 56, 63, 64, 65, 119, 120, 128, 1000, 300_001]) {
    const bytes = randomBytes(size)
    for (const step of [1, 7, 64, 65_536]) {
      if (step === 1 && size > 1000) continue
      const hash = sha256Chunks()
      for (let at = 0; at < size; at += step) hash.update(bytes.subarray(at, at + step))
      assert.equal(hash.digest(), createHash("sha256").update(bytes).digest("hex"), `${size} by ${step}`)
    }
  }
})

test("an apply may move an attachment's downloaded file instead of reading it; none is left behind", async (t) => {
  const root = await tempDir(t)
  const { url } = await sendPhotos(t, root, 2)
  const b = await phone(root, "b", url, async (entry, attachments) => {
    const [manifest] = entry.package.attachments
    const attachment = attachments.get(manifest.id)
    if (manifest.id === "p0.jpg") await rename(attachment.file, path.join(root, "moved.jpg"))
    else assert.equal(Buffer.from(await attachment.read()).toString(), "photo p1.jpg")
  })
  await b.sync()
  assert.deepEqual(await b.failedEntries(), [])
  assert.equal(await readFile(path.join(root, "moved.jpg"), "utf8"), "photo p0.jpg")
  assert.deepEqual(await downloadsOf(root, "b"), [])
})

test("an apply that fails after moving its file gets a fresh download for its next try", async (t) => {
  const root = await tempDir(t)
  const { url } = await sendPhotos(t, root, 1)
  let tries = 0
  const b = await phone(root, "b", url, async (entry, attachments) => {
    tries += 1
    await rename(attachments.get("p0.jpg").file, path.join(root, "moved.jpg"))
    if (tries === 1) throw new Error("disk busy")
  })
  await b.sync()
  assert.equal(tries, 2)
  assert.deepEqual(await b.failedEntries(), [])
})

test("downloads wait for the applies: no more than four entries' files are on disk at once", async (t) => {
  const root = await tempDir(t)
  const { url } = await sendPhotos(t, root, 12)
  let most = 0
  const b = await phone(root, "b", url, async () => {
    await new Promise((resolve) => setTimeout(resolve, 20))
    most = Math.max(most, (await downloadsOf(root, "b")).length)
  })
  await b.sync()
  assert.ok(most > 1 && most <= 4, `${most} files`)
})

test("a connection lost part way ends the sync; the next one starts clean and gets the file", async (t) => {
  const root = await tempDir(t)
  const { url } = await sendPhotos(t, root, 1)
  let cut = true
  const proxy = http.createServer((req, res) => {
    if (cut && req.method === "GET") {
      res.writeHead(200, { "content-length": "1000" })
      res.write("half", () => setTimeout(() => res.destroy(), 20))
      return
    }
    const target = new URL(url)
    req.pipe(http.request({ port: target.port, host: target.hostname, path: req.url, method: req.method, headers: req.headers }, (answer) => {
      res.writeHead(answer.statusCode, answer.headers)
      answer.pipe(res)
    }))
  })
  await new Promise((resolve) => proxy.listen(0, "127.0.0.1", resolve))
  t.after(() => { proxy.closeAllConnections(); proxy.close() })
  const seen = []
  const b = await phone(root, "b", `http://127.0.0.1:${proxy.address().port}/sync`, async (entry, attachments) => { seen.push(Buffer.from(await attachments.get("p0.jpg").read()).toString()) })
  await assert.rejects(b.sync(), (error) => error.offline === true)
  assert.deepEqual(await b.failedEntries(), [])
  cut = false
  await b.sync()
  assert.deepEqual(seen, ["photo p0.jpg"])
  assert.deepEqual(await downloadsOf(root, "b"), [])
})

test("files a killed app left in downloads go with the next sync", async (t) => {
  const root = await tempDir(t)
  const { url } = await sendPhotos(t, root, 1)
  await nodeFs.write(path.join(root, "b", encodeURIComponent(subject), "downloads", "left"), "half a file")
  await (await startClient(root, "b", url, hostFiles())).client.sync()
  assert.deepEqual(await downloadsOf(root, "b"), [])
})

test("a sign-in that ended during a download stops the sync; nothing is given up", async (t) => {
  const root = await tempDir(t)
  const { url, files } = await sendPhotos(t, root, 1)
  let signedIn = false
  const wrap = (real) => ({ ...real, get: (...args) => (signedIn ? real.get(...args) : Promise.reject(Object.assign(new Error("sign in"), { status: 401, offline: false }))) })
  const b = await startClient(root, "b", url, files, { wrap })
  await assert.rejects(b.client.sync(), { status: 401 })
  assert.deepEqual(await b.client.failedEntries(), [])
  signedIn = true
  await b.client.sync()
  assert.equal(b.applied.length, 1)
})

test("on the server a 401 from the host's own apply is still a try, and is given up after three", async (t) => {
  const root = await tempDir(t)
  let tries = 0
  const { server, url } = await startServer(t, root, { apply: async () => { tries += 1; throw Object.assign(new Error("drive sign-in"), { status: 401 }) } })
  const a = await startClient(root, "a", url, hostFiles())
  await a.client.appendChanges({ data: "one" })
  await a.client.sync()
  await server.whenIdle()
  assert.equal(tries, 3)
})

test("a missing attachment is passed over; the entry's other files still download to disk", async (t) => {
  const root = await tempDir(t)
  const files = hostFiles({ "a.jpg": "photo a", "b.jpg": "photo b" })
  const { server, url, host } = await startServer(t, root)
  const a = await startClient(root, "a", url, files)
  await a.client.appendChanges({ data: "two", attachments: [{ id: "a", path: "a.jpg" }, { id: "b", path: "b.jpg" }] })
  await a.client.sync()
  await server.whenIdle()
  const stored = host.files.get("server/a")
  host.files.delete("server/a")
  const seen = []
  const b = await phone(root, "b", url, async (entry, attachments) => {
    const [gone, kept] = ["a", "b"].map((id) => attachments.get(id))
    seen.push([gone.file ?? null, await gone.read(), await readFile(kept.file, "utf8"), (await downloadsOf(root, "b")).length])
    if (seen.length === 1) throw new Error("disk busy")
  })
  await b.sync()
  assert.deepEqual(seen, [[null, null, "photo b", 1], [null, null, "photo b", 1]])
  assert.deepEqual(await b.failedEntries(), [])
  assert.deepEqual(await downloadsOf(root, "b"), [])
  host.files.set("server/a", stored)
  const again = await startClient(root, "b", url, files)
  await again.client.resetPointer()
  await again.client.sync()
  assert.deepEqual(again.applied[0].bytes, ["photo a", "photo b"])
})

test("failures 0.2.1-1 recorded for a missing attachment are left out of the list", async (t) => {
  const root = await tempDir(t)
  const storage = createClientStorage(nodeFs, root, randomId)
  await storage.open(subject)
  await storage.addFailure({ id: "gone", position: 1, code: "attachment_download_missing", error: "HTTP 404" })
  await storage.addFailure({ id: "other", position: 2, error: "disk full" })
  assert.deepEqual((await storage.failures()).map((item) => item.id), ["other"])
})

test("resetPointer replays this install's own attachments, keeps the queue and send failures, and leaves other subjects", async (t) => {
  const root = await tempDir(t)
  const { url, files, a } = await sendPhotos(t, root, 1)
  assert.equal(a.applied[0].own, true)
  await a.client.appendChanges({ data: "unsent" })
  const storage = createClientStorage(nodeFs, path.join(root, "a"), randomId)
  await storage.open("user.5")
  await storage.setPointer(7)
  const id = await storage.clientId()
  await storage.open(subject)
  await storage.addFailure({ id: "send", position: null })
  await storage.addFailure({ id: "receive", position: 5 })
  await a.client.resetPointer()
  assert.deepEqual((await a.client.failedEntries()).map((item) => item.id), ["send"])
  const again = await startClient(root, "a", url, files)
  await again.client.sync()
  assert.deepEqual(again.applied[0], { data: { object: "photo", file: "p0.jpg", projectId: "P1" }, own: false, bytes: ["photo p0.jpg"] })
  assert.equal(again.applied[1].data, "unsent")
  await storage.open("user.5")
  assert.equal(await storage.pointer(), 7)
  assert.equal(await storage.clientId(), id)
})
