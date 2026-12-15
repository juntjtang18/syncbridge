import { ATTEMPTS, attachmentReader, messageOf, preparePackage, requireFunction, requireSubject, tryThrice } from "./client-contracts.js"
import { SYNC_LIMITS } from "./limits.js"
import { createLog, trace } from "./log.js"

// One install's side of one subject's log. appendChanges queues a change on disk. sync() sends the
// queue in batches (uploading each attachment, checked by hash, before its change), and applies
// every logged change after this install's pointer, in log order, moving the pointer as it goes.
// A change that fails three times (refused by the server, or not applied here) goes on the failure
// list and the sync moves on. A network failure ends the sync; the next one resumes where it stopped.
// An attachment the server no longer has is passed over: its entry applies without it. So is a file
// this install no longer has when sending: its change goes without it.
// Room: before a batch's attachments go up, the server is asked whether it can keep them; before
// received attachments are taken, this install's own room(bytes) is asked. No room on either side
// ends the sync as { status: "waiting", side, reason, … }: nothing is given up, no try is counted,
// and the queue or the pointer stays where it is for the next sync.
export function createClient({ storage, transport, sha256, randomId, log, sendBatch = SYNC_LIMITS.sendBatch, receivePage = SYNC_LIMITS.receivePage, downloads = SYNC_LIMITS.downloads, partSize = SYNC_LIMITS.partSize, partsAtOnce = SYNC_LIMITS.partsAtOnce }) {
  const sink = createLog(log)
  const listeners = new Set()
  let progress = { sent: 0, uploaded: 0, toSend: 0, received: 0, toReceive: 0 }
  let subject = null
  let applyChange = null
  let readAttachment = null
  let room = null
  let tail = Promise.resolve()

  function report(next) {
    progress = { ...progress, ...next }
    for (const listener of listeners) listener(progress)
  }

  function serial(work) {
    const run = tail.then(work, work)
    tail = run.catch(() => {})
    return run
  }

  function ready() {
    if (!subject) throw new Error("client is not initialized")
  }

  // Uploads the change's attachments not yet up, checks the server received the same bytes, and
  // keeps the upload ids on its outbox file, so a stop part way re-uploads nothing already sent.
  // A file larger than a part goes up in parts. A file this install no longer has (readAttachment
  // gives null) is bad data, not a fault, as a 404 is when receiving: it is passed over with a
  // `missing` log event and the change is sent without it. A read that throws still stops the sync.
  async function upload({ name, row }) {
    for (const manifest of row.package.attachments.filter((item) => !item.upload)) {
      const file = await sourceOf(await readAttachment(manifest))
      if (file == null) {
        row.package.attachments = row.package.attachments.filter((item) => item !== manifest)
        await storage.save(name, row)
        trace(sink, { side: "client", subject, step: "missing", id: row.id, detail: { attachmentId: manifest.id, sending: true } })
        continue
      }
      const hash = await file.hash()
      const put = file.size > partSize ? await sendParts(name, row, manifest, file, hash) : await transport.put(await file.whole())
      // The parts begun go either way: a file that did not arrive whole is sent afresh next time.
      delete manifest.parts
      if (put?.sha256 === hash && put.size === file.size) Object.assign(manifest, { upload: put.upload, sha256: hash, size: file.size })
      await storage.save(name, row)
      if (!manifest.upload) throw new Error(`attachment ${manifest.id} arrived changed`)
      trace(sink, { side: "client", subject, step: "put", id: row.id, detail: { attachmentId: manifest.id, upload: put.upload } })
    }
    report({ uploaded: progress.uploaded + 1 })
  }

  // Sends a file's parts not yet up, `partsAtOnce` at a time, noting each on the outbox file, then
  // asks the server to join them. Parts begun for other bytes or another part size start over. A
  // server missing a part answers 409: null, and the file is sent afresh.
  async function sendParts(name, row, manifest, file, hash) {
    if (manifest.parts?.sha256 !== hash || manifest.parts.partSize !== partSize) manifest.parts = { upload: randomId(), sha256: hash, partSize, sent: [] }
    const { upload, sent } = manifest.parts
    const count = Math.ceil(file.size / partSize)
    const todo = Array.from({ length: count }, (_, index) => index).filter((index) => !sent.includes(index))
    await inTurn(todo, partsAtOnce, async (index) => {
      await transport.putPart(upload, index, await file.part(index * partSize, partSize))
      sent.push(index)
      await storage.save(name, row)
      trace(sink, { side: "client", subject, step: "put-part", id: row.id, detail: { attachmentId: manifest.id, upload, index, of: count } })
    })
    return transport.join(upload, count).catch((error) => (error.status === 409 ? null : Promise.reject(error)))
  }

  // The bytes a batch's attachments bring: each one's known size, or its size measured. A file the
  // host gives by path is measured without being read.
  async function batchBytes(batch) {
    let total = 0
    for (const { row } of batch) {
      for (const manifest of row.package.attachments) total += Number.isFinite(manifest.size) ? manifest.size : (await sourceOf(await readAttachment(manifest)))?.size ?? 0
    }
    return total
  }

  // What readAttachment gave, as one shape: null (the file is gone), bytes (in memory already), or
  // { path } (a file this side reads a part at a time, so a large one is never in memory whole).
  async function sourceOf(found) {
    if (found == null) return null
    if (found instanceof Uint8Array) {
      return { size: found.byteLength, hash: () => sha256(found), whole: async () => found, part: async (start, length) => found.slice(start, start + length) }
    }
    if (typeof found?.path === "string" && found.path) {
      const { path } = found
      const size = await storage.fileSize(path)
      if (!Number.isInteger(size) || size < 0) throw new Error(`attachment file ${path} has no size`)
      return {
        size,
        hash: () => storage.fileHash(path),
        // Whole only when no larger than a part.
        whole: async () => (await storage.readFileRange(path, 0, size)),
        part: async (start, length) => {
          const bytes = await storage.readFileRange(path, start, length)
          if (bytes.byteLength !== Math.min(length, size - start)) throw new Error(`attachment file ${path} changed while it was sent`)
          return bytes
        },
      }
    }
    throw new TypeError("readAttachment must give bytes, { path } or null")
  }

  // The entries of a page this install has room for, in order, up to the first that does not fit.
  async function fitting(entries) {
    if (!room) return { take: entries }
    let total = 0
    for (const [index, entry] of entries.entries()) {
      const bytes = entry.package.attachments.reduce((sum, manifest) => sum + (Number.isFinite(manifest.size) ? manifest.size : 0), 0)
      if (bytes === 0) continue
      total += bytes
      const answer = await room(total)
      if (answer !== true) return { take: entries.slice(0, index), wait: answer && typeof answer === "object" ? answer : {} }
    }
    return { take: entries }
  }

  // No room on `side`: the sync ends here, keeping everything, and says why.
  function waiting(side, details) {
    const { room: _room, error: _error, code: _code, ...rest } = details || {}
    trace(sink, { side: "client", subject, step: "waiting", detail: { side, ...rest } })
    return { status: "waiting", side, reason: "no_room", ...rest }
  }

  // The server refused a change: try it again (its attachments uploaded afresh) up to three times.
  async function refused({ name, row }, error) {
    const attempts = (row.attempts || 0) + 1
    trace(sink, { side: "client", subject, step: "refused", id: row.id, attempt: attempts, error })
    if (attempts < ATTEMPTS) {
      const attachments = row.package.attachments.map(({ id, path, contentType }) => ({ id, path, ...(contentType ? { contentType } : {}) }))
      await storage.save(name, { ...row, attempts, package: { ...row.package, attachments } })
      return
    }
    await storage.addFailure({ id: row.id, position: null, error: `send failed after ${ATTEMPTS} attempts: ${error}`, failedAt: new Date().toISOString() })
    await storage.remove(name)
  }

  // Downloads an entry's attachments to files (id → path), each checked against its hash. A host's
  // own change logs none: its stored copy is current. A file the server no longer has (404) is bad
  // data, not a fault: it is passed over with a warning, and the entry applies without it (its read()
  // gives null). `stopped()` ends a download no longer wanted.
  async function download(entry, stopped) {
    const files = new Map()
    try {
      for (const manifest of entry.package.attachments) {
        const path = storage.downloadPath()
        files.set(manifest.id, path)
        if (!await fetchFile(entry, manifest, path, stopped)) {
          await discard(new Map([[manifest.id, path]]))
          files.delete(manifest.id)
          trace(sink, { side: "client", subject, step: "missing", id: entry.id, detail: { attachmentId: manifest.id } })
          continue
        }
        if (manifest.sha256 && (await storage.fileSize(path) !== manifest.size || await storage.fileHash(path) !== manifest.sha256)) throw new Error(`attachment ${manifest.id} arrived changed`)
      }
      if (stopped()) throw new Error("sync stopped")
      return files
    } catch (error) {
      await discard(files)
      throw error
    }
  }

  // Writes one attachment to `path`; false when the server no longer has it.
  async function fetchFile(entry, manifest, path, stopped) {
    const file = await storage.createFile(path)
    try {
      await transport.get(subject, entry.id, manifest.id, (bytes) => {
        if (stopped()) throw new Error("sync stopped")
        return file.write(bytes)
      })
      return true
    } catch (error) {
      if (error?.status === 404) return false
      throw error
    } finally {
      await file.close()
    }
  }

  // Removes downloaded files; one the host moved is already gone. One left goes with the next sync.
  async function discard(files) {
    for (const path of files.values()) await Promise.resolve(storage.removeFile(path)).catch(() => {})
  }

  // Applies one entry, then removes its downloaded files, applied or not: another try downloads afresh.
  async function apply(entry, files) {
    const read = async (manifest) => {
      if (!files.has(manifest.id)) return null
      const bytes = await storage.readFile(files.get(manifest.id))
      if (!bytes) throw new Error(`attachment ${manifest.id} is no longer in its downloaded file`)
      return bytes
    }
    try {
      await applyChange(entry, attachmentReader(entry.package.attachments, read, (manifest) => files.get(manifest.id)))
    } finally {
      await discard(files)
    }
  }

  // Applies each entry in order and moves the pointer past it. Downloads run ahead: at most
  // `downloads` entries are downloading or waiting to be applied, so their files stay few. A sign-in
  // that ended (401) stops the sync like a network failure: no change is given up for it.
  async function receive(entries) {
    const fetched = ahead(entries, downloads, download)
    try {
      for (const [index, entry] of entries.entries()) await receiveOne(entry, fetched.items[index])
    } finally {
      fetched.stop()
    }
  }

  async function receiveOne(entry, fetched) {
    const failure = await tryThrice(async () => apply(entry, await fetched.retry()), (error) => error?.offline || error?.status === 401)
    fetched.done()
    if (failure) {
      trace(sink, { side: "client", subject, step: "apply-failed", id: entry.id, error: messageOf(failure) })
      await storage.addFailure({ id: entry.id, position: entry.position, error: `apply failed after ${ATTEMPTS} attempts: ${messageOf(failure)}`, data: identityOf(entry), object: entry.package.data?.object, code: failure.code, failedAt: new Date().toISOString() })
    } else {
      trace(sink, { side: "client", subject, step: "applied", id: entry.id, detail: { position: entry.position } })
    }
    await storage.setPointer(entry.position)
    report({ received: progress.received + 1 })
  }

  return {
    async init(nextSubject, nextApplyChange, options = {}) {
      requireSubject(nextSubject)
      requireFunction(nextApplyChange, "applyChange")
      if (options.readAttachment !== undefined) requireFunction(options.readAttachment, "readAttachment")
      if (options.room !== undefined) requireFunction(options.room, "room")
      await storage.open(nextSubject)
      subject = nextSubject
      applyChange = nextApplyChange
      readAttachment = options.readAttachment
      room = options.room ?? null
    },

    async appendChanges(input) {
      ready()
      const row = { id: randomId(), package: preparePackage(input) }
      await storage.append(row)
      trace(sink, { side: "client", subject, step: "append", id: row.id })
      return { id: row.id }
    },

    sync() {
      return serial(async () => {
        ready()
        await storage.clearDownloads()
        const clientId = await storage.clientId()
        report({ sent: 0, uploaded: 0, toSend: await storage.queued(), received: 0, toReceive: 0 })
        for (;;) {
          const batch = await storage.outbox(sendBatch)
          // Ask before uploading: a server without room takes nothing, and this batch waits here.
          const bytes = await batchBytes(batch)
          if (bytes > 0) {
            const asked = await transport.room(subject, bytes)
            if (asked?.room !== true) return waiting("server", asked)
          }
          for (const item of batch) await upload(item)
          const pointer = await storage.pointer()
          trace(sink, { side: "client", subject, step: "post", detail: { pointer, ids: batch.map((item) => item.row.id) } })
          // While changes are left to send, take no entries back: send first, then receive.
          let answer
          try {
            answer = await transport.post({ subject, pointer, clientId, changes: batch.map((item) => item.row), page: batch.length ? 0 : receivePage })
          } catch (error) {
            if (error?.code === "no_room") return waiting("server", error.details)
            throw error
          }
          const accepted = new Set(answer.acceptedIds)
          for (const item of batch) if (accepted.has(item.row.id)) await storage.remove(item.name)
          if (answer.refused) await refused(batch.find((item) => item.row.id === answer.refused.id), answer.refused.error)
          trace(sink, { side: "client", subject, step: "ack", detail: { acceptedIds: answer.acceptedIds, refused: answer.refused, entries: answer.entries.length } })
          report({ sent: progress.sent + accepted.size, toReceive: progress.received + answer.remaining })
          const { take, wait } = await fitting(answer.entries)
          await receive(take)
          if (wait) return waiting("client", wait)
          if (batch.length === 0 && !answer.more) return { status: "succeed" }
        }
      })
    },

    async failedEntries() {
      ready()
      return storage.failures()
    },

    /**
     * The next sync() replays this subject's log from its start, with this install's own attachments.
     * Queued changes stay, and so do the app's files. Receive failures are cleared, to be tried again,
     * unless `preserveFailures`.
     */
    resetPointer(options) {
      return serial(async () => { ready(); await storage.resetPointer(options) })
    },

    /** Calls `listener({ sent, uploaded, toSend, received, toReceive })` as a sync() moves. */
    onProgress(listener) {
      listeners.add(listener)
      return () => { listeners.delete(listener) }
    },
  }
}

// Runs work(item) for each item in order, at most `limit` at a time. After a failure no new item
// starts; it throws the first failure once the running ones end.
async function inTurn(items, limit, work) {
  const queue = [...items]
  let failed = false
  const worker = async () => {
    while (queue.length && !failed) await work(queue.shift()).catch((error) => { failed = true; throw error })
  }
  const settled = await Promise.allSettled(Array.from({ length: limit }, worker))
  const failure = settled.find((result) => result.status === "rejected")
  if (failure) throw failure.reason
}

// What a change is about, for its failure record.
function identityOf(entry) {
  const keys = ["object", "id", "projectId", "inspectionId", "locationId", "groupId", "file"]
  return Object.fromEntries(keys.filter((key) => typeof entry.package.data?.[key] === "string").map((key) => [key, entry.package.data[key]]))
}

// Starts work(item, stopped) for each item in order, at most `limit` started and not yet done().
// Each of `items` is { retry(), done() }: the first retry() returns the started work's outcome, a
// later one runs it again (so a failed download is tried afresh by the caller's retries). stop()
// starts no more, and stopped() is true from then on.
function ahead(entries, limit, work) {
  let active = 0
  let stopped = false
  const waiting = []
  const run = (entry) => work(entry, () => stopped)
  const start = () => {
    while (!stopped && active < limit && waiting.length) {
      active += 1
      waiting.shift()()
    }
  }
  const items = entries.map((entry) => {
    let first = new Promise((resolve, reject) => waiting.push(() => run(entry).then(resolve, reject)))
    first.catch(() => {})
    return {
      retry() {
        if (!first) return run(entry)
        const result = first
        first = null
        return result
      },
      done() {
        active -= 1
        start()
      },
    }
  })
  start()
  return { items, stop() { stopped = true } }
}
