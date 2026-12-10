// The client's HTTP calls, over fetch (Node 22 and Expo both have it). A non-2xx answer throws an
// error carrying `status`. A request that got no answer, or a 5xx (the server restarting or busy),
// throws one marked `offline`: the sync stops and resumes next time, using none of a change's tries.
// A busy server's 503 also carries `retryAfter`, the seconds it asked the client to wait. A JSON
// answer's `code` and its other fields come along as `code` and `details`.
export function createFetchTransport({ url, headers, fetch: fetchImpl }) {
  const request = fetchImpl ?? globalThis.fetch.bind(globalThis)

  async function call(target, init) {
    const extra = typeof headers === "function" ? await headers() : {}
    const response = await request(target, { credentials: "include", ...init, headers: { ...extra, ...init.headers } })
      .catch((error) => { throw Object.assign(error instanceof Error ? error : new Error(String(error)), { offline: true }) })
    if (response.ok) return response
    const text = await response.text().catch(() => "")
    let message = text || `HTTP ${response.status}`
    let details = null
    try {
      details = JSON.parse(text)
      message = details?.error || message
    } catch { /* not JSON */ }
    const retryAfter = Number(response.headers?.get?.("retry-after"))
    throw Object.assign(new Error(message), {
      status: response.status,
      offline: response.status >= 500,
      ...(Number.isFinite(retryAfter) && retryAfter > 0 ? { retryAfter } : {}),
      ...(details && typeof details === "object" ? { code: details.code, details } : {}),
    })
  }

  return {
    // Uploads bytes; the server answers { upload, sha256, size } for this one upload.
    async put(bytes) {
      const response = await call(url, {
        method: "PUT",
        headers: { "content-type": "application/octet-stream", "content-length": String(bytes.byteLength) },
        body: bytes,
      })
      return response.json()
    },

    // One part of an upload sent in parts, under the upload id the client chose.
    async putPart(upload, index, bytes) {
      const response = await call(withQuery(url, { upload, part: index }), {
        method: "PUT",
        headers: { "content-type": "application/octet-stream", "content-length": String(bytes.byteLength) },
        body: bytes,
      })
      return response.json()
    },

    // Asks the server to join the upload's parts: { upload, sha256, size }, as for a whole upload.
    async join(upload, parts) {
      const response = await call(withQuery(url, { upload, parts }), { method: "PUT", headers: { "content-length": "0" } })
      return response.json()
    },

    async post(body) {
      const response = await call(url, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body) })
      return response.json()
    },

    // May `bytes` of attachments come? { room: true } or { room: false, reason, … }.
    async room(subject, bytes) {
      const response = await call(withQuery(url, { subject, room: bytes }), { method: "GET", headers: {} })
      return response.json()
    },

    // One attachment of one logged change, handed to `write` a chunk at a time as it arrives: a whole
    // file in memory is more than a phone may hold. A connection lost part way is `offline`.
    async get(subject, entry, attachment, write) {
      const response = await call(withQuery(url, { subject, entry, attachment }), { method: "GET", headers: {} })
      const reader = response.body?.getReader()
      if (!reader) return
      try {
        for (;;) {
          const { done, value } = await reader.read()
            .catch((error) => { throw Object.assign(error instanceof Error ? error : new Error(String(error)), { offline: true }) })
          if (done) return
          await write(value)
        }
      } catch (error) {
        reader.cancel().catch(() => {})
        throw error
      }
    },
  }
}

function withQuery(url, query) {
  const target = new URL(url)
  for (const [key, value] of Object.entries(query)) target.searchParams.set(key, String(value))
  return target.toString()
}
