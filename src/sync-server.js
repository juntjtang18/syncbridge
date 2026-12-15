import { createReadStream } from "node:fs"
import { pipeline } from "node:stream/promises"
import { asBytes, attachmentReader, loggedPackage, messageOf, requireFunction, requireSubject, tryThrice } from "./client-contracts.js"
import { randomId } from "./contracts.js"
import { filesInTurn, hashOf, writeHashed } from "./hash-stream.js"
import { SYNC_LIMITS } from "./limits.js"
import { createLog, trace } from "./log.js"

// How far down the waiting queue the scheduler looks for changes it may start.
const APPLY_WINDOW = 200

// The server: one ordered log per subject, in SQLite. HTTP on /sync:
//   PUT   bytes → { upload, sha256, size }: one upload, kept until its change is applied
//   POST  { subject, pointer, clientId, changes, page } → { acceptedIds, refused?, entries, more, remaining }
//   GET   ?subject=&entry=&attachment= → one attachment of one logged change
//   GET   ?subject=&room=<bytes> → { room: true } or { room: false, reason, … }: may that many bytes come?
// Room: before a client's attachments come, the host's room(bytes) says whether it can keep them, with
// the bytes taken but not yet applied added in. No → nothing is taken and the client keeps its queue:
// it is waiting, not failing. A post whose batch has no room is answered 409 { code: "no_room", … }.
// Accepted changes are applied through the host's applyChange. Each subject is scheduled on its own,
// so one user's backlog never holds up another's: up to `applyConcurrency` of a subject's changes at
// once, the same applyKey one at a time in log order, different keys side by side, no key alone
// (within that subject). An apply that fails three times goes on the failure list.
export function createServer({ storage, currentSubject, log, applyConcurrency = SYNC_LIMITS.applyConcurrency, maxRequests = SYNC_LIMITS.maxRequests, busyRetryAfter = SYNC_LIMITS.busyRetryAfter }) {
  const callbacks = new Map()
  const waiting = new Map()
  // Each subject's applies in flight: subject → (id → { key, done }).
  const running = new Map()
  const sink = createLog(log)
  let stopped = false
  let inFlight = 0

  // Starts what one subject may apply now. It runs again when one of that subject's applies ends,
  // so the work for each finished apply stays inside its own subject, however many subjects wait.
  function schedule(subject) {
    if (stopped || !callbacks.has(subject)) return
    const mine = running.get(subject) ?? new Map()
    running.set(subject, mine)
    for (const row of startable(storage.unprocessedHead(subject, APPLY_WINDOW), mine)) {
      const done = applyRow(row)
        .catch((error) => trace(sink, { side: "server", subject, step: "error", id: row.id, error: messageOf(error) }))
        .finally(() => { mine.delete(row.id); schedule(subject) })
      mine.set(row.id, { key: keyOf(row), done })
    }
    if (mine.size === 0) running.delete(subject)
  }

  // Resolves once no apply is in flight, for one subject or for all: each one that ends may have
  // started the next.
  async function idle(subject) {
    for (;;) {
      const groups = subject === undefined ? [...running.values()] : [running.get(subject) ?? new Map()]
      const all = groups.flatMap((mine) => [...mine.values()].map((item) => item.done))
      if (all.length === 0) return
      await Promise.allSettled(all)
    }
  }

  function keyOf(row) {
    const key = callbacks.get(row.subject)?.applyKey?.(row)
    return typeof key === "string" && key ? `${row.subject}\n${key}` : null
  }

  // One subject's rows to start now, oldest first: a keyed row no earlier row holds the key of, or a
  // keyless row with nothing before it. Nothing passes a keyless row.
  function startable(rows, running) {
    const chosen = []
    const held = new Set([...running.values()].map((item) => item.key))
    for (const row of rows) {
      if (running.size + chosen.length >= applyConcurrency) break
      if (running.has(row.id)) continue
      const key = keyOf(row)
      if (key === null) {
        if (held.size === 0 && chosen.length === 0) chosen.push(row)
        break
      }
      if (!held.has(key) && !held.has(null)) chosen.push(row)
      held.add(key)
    }
    return chosen
  }

  async function applyRow(row) {
    const { applyChange, onApplyFailure } = callbacks.get(row.subject)
    const original = onApplyFailure ? structuredClone(row.package) : null
    let moved = null
    const failure = await tryThrice(async () => {
      const applied = await applyChange(
        { id: row.id, position: row.position, package: row.package },
        // `file` is the upload on this server's disk: the host may stream it to its store, or move it.
        attachmentReader(row.package.attachments, (manifest) => storage.readUpload(manifest.upload),
          (manifest) => (manifest.upload ? storage.uploadPath(manifest.upload) : undefined)),
      )
      moved = applied?.attachments
    })
    if (moved) storage.setAttachmentPaths(row.subject, row.id, moved)
    if (failure) storage.recordFailure(row.subject, row.position, row.id, `apply failed after 3 attempts: ${messageOf(failure)}`)
    if (failure && onApplyFailure) {
      try {
        await onApplyFailure({ subject: row.subject, attempts: 3, error: failure,
          entry: { id: row.id, position: row.position, package: original,
            clientId: storage.entryById(row.subject, row.id)?.clientId ?? null } })
      } catch (error) {
        // Best effort by contract: archiving must not block subsequent synchronization.
        trace(sink, { side: "server", subject: row.subject, step: "failure-archive-failed", id: row.id,
          error: "failure archive callback failed" })
      }
    }
    for (const manifest of row.package.attachments) storage.dropUpload(manifest.upload)
    storage.dequeue(row.subject, row.id)
    trace(sink, { side: "server", subject: row.subject, step: failure ? "apply-failed" : "applied", id: row.id, error: failure ? messageOf(failure) : undefined })
    const waiter = waiting.get(`${row.subject}\n${row.id}`)
    waiting.delete(`${row.subject}\n${row.id}`)
    if (waiter) (failure ? waiter.reject(failure) : waiter.resolve())
  }

  // A change from a client: logged once (a resend is a no-op), each attachment's upload present.
  function accept(subject, change, clientId) {
    if (typeof change?.id !== "string" || !change.id) throw new TypeError("change.id is required")
    if (storage.entryById(subject, change.id)) return
    const packageValue = loggedPackage(change.package)
    for (const manifest of packageValue.attachments) {
      if (storage.uploadSize(manifest.upload) !== manifest.size) throw new Error(`upload of attachment ${manifest.id} is missing or incomplete`)
    }
    const stored = storage.appendEntry(subject, change.id, packageValue, clientId)
    storage.enqueue(subject, stored.position, change.id, packageValue)
  }

  // An upload: a whole file (no query), one part of a file (`upload`, `part`), or the ask to join a
  // file's parts (`upload`, `parts`, no body). The client names an upload sent in parts.
  async function handlePut(req, res, query) {
    const upload = query.get("upload")
    if (upload === null) await putWhole(req, res)
    else if (query.has("part")) await putPart(req, res, upload, partNumber(query.get("part"), 0))
    else await join(req, res, upload, partNumber(query.get("parts"), 1))
  }

  async function putWhole(req, res) {
    const temp = storage.uploadTemp()
    try {
      const written = await writeHashed(req, temp)
      const upload = randomId()
      storage.commitUpload(upload, temp)
      trace(sink, { side: "server", step: "put", detail: { upload, size: written.size } })
      sendJson(res, 200, { upload, sha256: written.hash, size: written.size })
    } finally {
      storage.discard(temp)
    }
  }

  async function putPart(req, res, upload, index) {
    const temp = storage.uploadTemp()
    try {
      const written = await writeHashed(req, temp)
      storage.commitPart(upload, index, temp)
      trace(sink, { side: "server", step: "put-part", detail: { upload, index, size: written.size } })
      sendJson(res, 200, { upload, part: index, size: written.size })
    } finally {
      storage.discard(temp)
    }
  }

  // Joins parts 0 … parts-1 in order into the upload, and answers as for a whole one. Asked again
  // (its answer lost), it answers from the joined file. A part missing is 409 with the missing list.
  async function join(req, res, upload, parts) {
    req.resume()
    if (storage.uploadSize(upload) === null) {
      const missing = storage.missingParts(upload, parts)
      if (missing.length) {
        trace(sink, { side: "server", step: "join-missing", detail: { upload, parts, missing: missing.length } })
        sendJson(res, 409, { error: "parts of this upload are missing", missing })
        return
      }
      const temp = storage.uploadTemp()
      try {
        await writeHashed(filesInTurn(storage.partPaths(upload, parts)), temp)
        storage.commitUpload(upload, temp)
      } finally {
        storage.discard(temp)
      }
      storage.dropParts(upload)
    }
    const written = await hashOf(createReadStream(storage.uploadPath(upload)))
    trace(sink, { side: "server", step: "join", detail: { upload, parts, size: written.size } })
    sendJson(res, 200, { upload, sha256: written.hash, size: written.size })
  }

  async function handlePost(req, res) {
    const body = await readJson(req)
    const subject = requireSubject(body.subject)
    if (currentSubject && subject !== await currentSubject(req)) {
      sendJson(res, 409, { error: "the sync account changed; sign in again" })
      return
    }
    if (!callbacks.has(subject)) throw new Error(`subject is not initialized: ${subject}`)
    // Room is checked before anything is taken, for a client that did not ask first or asked late.
    const changes = Array.isArray(body.changes) ? body.changes : []
    const room = await roomFor(subject, changes.filter((change) => !storage.entryById(subject, change?.id)).reduce((total, change) => total + bytesOf(change?.package?.attachments), 0))
    if (room !== true) {
      trace(sink, { side: "server", subject, step: "no-room", detail: room })
      sendJson(res, 409, { code: "no_room", error: "no room for these changes", ...room })
      return
    }
    const pointer = Number.isInteger(body.pointer) && body.pointer >= 0 ? body.pointer : 0
    const page = Number.isInteger(body.page) && body.page >= 0 ? body.page : SYNC_LIMITS.receivePage
    const acceptedIds = []
    let refused
    for (const change of changes) {
      try {
        accept(subject, change, body.clientId)
        acceptedIds.push(change.id)
      } catch (error) {
        refused = { id: change?.id, error: messageOf(error) }
        break
      }
    }
    schedule(subject)
    // This client's own changes come back in log order without their attachments: it has them.
    const entries = storage.page(subject, pointer, page).map((entry) => entry.clientId && entry.clientId === body.clientId
      ? { id: entry.id, position: entry.position, package: { data: entry.package.data, attachments: [] }, own: true }
      : { id: entry.id, position: entry.position, package: entry.package })
    const remaining = storage.countAfter(subject, pointer)
    trace(sink, { side: "server", subject, step: "ack", detail: { pointer, accepted: acceptedIds.length, refused, entries: entries.length } })
    sendJson(res, 200, { acceptedIds, ...(refused ? { refused } : {}), entries, more: remaining > entries.length, remaining })
  }

  // The host's answer to "may `bytes` more come?": true, or why not ({ reason, … }). Bytes taken but
  // not yet applied are added in, so the host's count of what it holds is enough. No callback: true.
  async function roomFor(subject, bytes) {
    const room = callbacks.get(subject)?.room
    if (!room || bytes === 0) return true
    const answer = await room(bytes + storage.queuedBytes(subject))
    return answer === true ? true : { reason: "no_room", ...(answer && typeof answer === "object" ? answer : {}) }
  }

  async function handleRoom(res, subject, value) {
    const bytes = Number(value)
    if (!Number.isSafeInteger(bytes) || bytes < 0) throw new TypeError("room is invalid")
    if (!callbacks.has(subject)) throw new Error(`subject is not initialized: ${subject}`)
    const room = await roomFor(subject, bytes)
    if (room !== true) trace(sink, { side: "server", subject, step: "no-room", detail: room })
    sendJson(res, 200, room === true ? { room: true } : { room: false, ...room })
  }

  // The change's own upload while it waits to be applied; the host's stored copy after.
  async function handleGet(req, res, query) {
    const subject = currentSubject ? await currentSubject(req) : query.get("subject")
    if (query.has("room")) {
      await handleRoom(res, subject, query.get("room"))
      return
    }
    const entry = subject ? storage.entryById(subject, query.get("entry")) : null
    const manifest = entry?.package.attachments.find((item) => item.id === query.get("attachment"))
    const size = manifest?.upload ? storage.uploadSize(manifest.upload) : null
    if (size !== null) {
      res.writeHead(200, { "Content-Type": "application/octet-stream", "Content-Length": size })
      await pipeline(createReadStream(storage.uploadPath(manifest.upload)), res)
      return
    }
    const readAttachment = callbacks.get(subject)?.readAttachment
    // readAttachment answers null for a file that is not there (404: the receiver passes it over) and
    // throws on a failure to read (500: the receiver stops and comes back). The receiver checks the
    // bytes against the logged hash, so a stored copy that changed is a try there too.
    // It may give bytes, or a stream (0.4.0: async iterable of bytes, as a Node stream or S3's body
    // is), sent as it is read, so a large file is never in this server's memory whole.
    const found = manifest && readAttachment ? await readAttachment(manifest) : null
    if (!found) {
      sendJson(res, 404, { error: "attachment not found" })
      return
    }
    if (!(found instanceof Uint8Array) && typeof found[Symbol.asyncIterator] === "function") {
      await sendStream(res, found, Number.isInteger(manifest.size) ? manifest.size : undefined)
      return
    }
    const bytes = asBytes(found, "attachment")
    res.writeHead(200, { "Content-Type": "application/octet-stream", "Content-Length": bytes.byteLength })
    res.end(Buffer.from(bytes))
  }

  // Sends a host's stream. With the logged size it is the Content-Length, and a stream that comes out
  // longer or shorter breaks the response rather than ending it: the client then tries again.
  async function sendStream(res, source, size) {
    res.writeHead(200, { "Content-Type": "application/octet-stream", ...(size === undefined ? {} : { "Content-Length": size }) })
    await pipeline(source, async function* (chunks) {
      let sent = 0
      for await (const chunk of chunks) {
        sent += chunk.byteLength ?? chunk.length
        if (size !== undefined && sent > size) throw new Error("attachment stream is longer than its logged size")
        yield chunk
      }
      if (size !== undefined && sent !== size) throw new Error("attachment stream is shorter than its logged size")
    }, res)
  }

  return {
    init(subject, applyChange, options = {}) {
      requireSubject(subject)
      requireFunction(applyChange, "applyChange")
      if (callbacks.has(subject)) throw new Error(`subject already initialized: ${subject}`)
      if (options.onApplyFailure !== undefined) requireFunction(options.onApplyFailure, "onApplyFailure")
      if (options.room !== undefined) requireFunction(options.room, "room")
      callbacks.set(subject, { applyChange, readAttachment: options.readAttachment, applyKey: options.applyKey, onApplyFailure: options.onApplyFailure, room: options.room })
      schedule(subject)
    },

    async handle(req, res) {
      // Past capacity: say so at once. The body is not read, so the connection closes after.
      if (inFlight >= maxRequests) {
        trace(sink, { side: "server", step: "busy", detail: { inFlight } })
        req.resume()
        sendJson(res, 503, { error: "the sync server is busy; try again shortly" }, { "Retry-After": String(busyRetryAfter), Connection: "close" })
        return
      }
      inFlight += 1
      try {
        const query = new URL(req.url || "/", "http://localhost").searchParams
        if (req.method === "PUT") await handlePut(req, res, query)
        else if (req.method === "POST") await handlePost(req, res)
        else if (req.method === "GET") await handleGet(req, res, query)
        else sendJson(res, 405, { error: "method not allowed" })
      } catch (error) {
        trace(sink, { side: "server", step: "error", error: messageOf(error) })
        if (res.headersSent) res.destroy()
        else sendJson(res, error instanceof TypeError || error instanceof SyntaxError ? 400 : 500, { error: messageOf(error) })
      } finally {
        inFlight -= 1
      }
    },

    // A change made by the host itself, logged for every client. With `apply` it also goes through
    // the host's applyChange, in log order with the clients' changes, and resolves once applied.
    // Its attachments ({ id, path }) are the host's stored copies, read through readAttachment when
    // a client downloads them. They carry no hash: the copy at `path` is current, so a client behind
    // by a version gets the newer bytes, which is what the last change logged leaves anyway.
    async appendChanges(subject, input, { apply = false } = {}) {
      requireSubject(subject)
      const id = randomId()
      const packageValue = { data: input.data, attachments: (input.attachments || []).map(storedCopy) }
      const stored = storage.appendEntry(subject, id, packageValue, null)
      if (!apply) return { id, position: stored.position }
      const applied = new Promise((resolve, reject) => waiting.set(`${subject}\n${id}`, { resolve, reject }))
      storage.enqueue(subject, stored.position, id, packageValue)
      schedule(subject)
      await applied
      return { id, position: stored.position }
    },

    entriesBetween: (subject, after, before) => storage.entriesBetween(subject, after, before),
    failedEntries: (subject) => storage.failedEntries(subject),
    // Subjects with changes still waiting, so a restarted host can init them and let them apply.
    pendingSubjects: () => storage.pendingSubjects(),
    // With a subject, waits for that subject's applies only: another's backlog never holds it up.
    whenIdle: (subject) => idle(subject),

    async close() {
      stopped = true
      await idle()
      storage.close()
    },
  }
}

// A part index (from 0) or a part count (from 1), up to maxParts.
function partNumber(value, from) {
  const number = Number(value)
  if (value === null || value === "" || !Number.isInteger(number) || number < from || number > SYNC_LIMITS.maxParts) throw new TypeError("part is invalid")
  return number
}

// The bytes a change's attachments bring, by the sizes they declare.
function bytesOf(attachments) {
  return (Array.isArray(attachments) ? attachments : []).reduce((total, manifest) => total + (Number.isFinite(manifest?.size) ? manifest.size : 0), 0)
}

function storedCopy(manifest) {
  if (typeof manifest?.id !== "string" || typeof manifest.path !== "string") throw new TypeError("attachment is invalid")
  return { id: manifest.id, path: manifest.path, ...(manifest.contentType ? { contentType: manifest.contentType } : {}) }
}

async function readJson(req) {
  const chunks = []
  for await (const chunk of req) chunks.push(chunk)
  const body = JSON.parse(Buffer.concat(chunks).toString("utf8"))
  if (body === null || typeof body !== "object" || Array.isArray(body)) throw new TypeError("request must be an object")
  return body
}

function sendJson(res, status, body, headers = {}) {
  const text = JSON.stringify(body)
  res.writeHead(status, { "Content-Type": "application/json", "Content-Length": Buffer.byteLength(text), ...headers })
  res.end(text)
}
