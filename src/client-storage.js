// The code 0.2.1-1 gave a failure whose attachment the server no longer had.
const MISSING = "attachment_download_missing"

// The client's files, for one subject, over a small file adapter `fs`:
//   read(path) → bytes | null · write(path, text | bytes) (atomic) · list(dir) → names · remove(path)
//   create(path) → { write(bytes), close() } · size(path) · hash(path) → sha256, in hex
//   readRange(path, offset, length) → bytes: part of a file, so a large one is never read whole
//
//   <dataDir>/client-id                       this install's id
//   <dataDir>/<subject>/outbox/<seq>-<id>.json one queued change each, oldest first by name
//   <dataDir>/<subject>/client-id             its own id, for a subject whose pointer was reset
//   <dataDir>/<subject>/pointer               the last log position applied here
//   <dataDir>/<subject>/downloads/<id>        an attachment downloaded and not yet applied
//   <dataDir>/<subject>/failures.json         changes given up after three tries
export function createClientStorage(fs, dataDir, randomId) {
  const root = dataDir.replace(/\/+$/, "")
  let base = ""
  let seq = 0

  const text = async (path) => {
    const bytes = await fs.read(path)
    return bytes ? new TextDecoder().decode(bytes) : null
  }
  const json = async (path, fallback) => JSON.parse((await text(path)) ?? JSON.stringify(fallback))

  return {
    async open(subject) {
      base = `${root}/${encodeURIComponent(subject)}`
      const names = await fs.list(`${base}/outbox`)
      seq = names.length ? Number(names.at(-1).split("-")[0]) : 0
    },

    async clientId() {
      const own = await text(`${base}/client-id`)
      if (own) return own.trim()
      const saved = await text(`${root}/client-id`)
      if (saved) return saved.trim()
      const id = randomId()
      await fs.write(`${root}/client-id`, id)
      return id
    },

    async append(row) {
      seq += 1
      await fs.write(`${base}/outbox/${String(seq).padStart(12, "0")}-${row.id}.json`, JSON.stringify(row))
    },

    // The oldest `limit` queued changes, each with the file name it is saved under.
    async outbox(limit = Infinity) {
      const names = (await fs.list(`${base}/outbox`)).slice(0, limit)
      return Promise.all(names.map(async (name) => ({ name, row: await json(`${base}/outbox/${name}`, null) })))
    },

    async queued() {
      return (await fs.list(`${base}/outbox`)).length
    },

    save(name, row) {
      return fs.write(`${base}/outbox/${name}`, JSON.stringify(row))
    },

    remove(name) {
      return fs.remove(`${base}/outbox/${name}`)
    },

    async pointer() {
      return Number((await text(`${base}/pointer`)) ?? 0)
    },

    setPointer(position) {
      return fs.write(`${base}/pointer`, String(position))
    },

    // Back to the log's start. The new id comes first, so the server sends this install its own old
    // attachments too; a stop between the writes only replays more. The outbox stays.
    async resetPointer({ preserveFailures = false } = {}) {
      await fs.write(`${base}/client-id`, randomId())
      if (!preserveFailures) {
        const failures = await json(`${base}/failures.json`, [])
        await fs.write(`${base}/failures.json`, JSON.stringify(failures.filter((failure) => failure.position == null)))
      }
      await fs.write(`${base}/pointer`, "0")
    },

    // Before 0.2.2 a missing attachment was given up as a failure; it is passed over now, so those
    // old entries are left out (0.2.1-1 marked them with a code).
    async failures() {
      return (await json(`${base}/failures.json`, [])).filter((failure) => failure.code !== MISSING && !String(failure.error).endsWith(": attachment not found"))
    },

    // Replaces an earlier failure of the same change.
    async addFailure(failure) {
      const others = (await json(`${base}/failures.json`, [])).filter((item) => item.id !== failure.id)
      await fs.write(`${base}/failures.json`, JSON.stringify([...others, failure]))
    },

    // A new download's file; nothing is written yet.
    downloadPath() {
      return `${base}/downloads/${randomId()}`
    },

    createFile: (path) => fs.create(path),
    readFile: (path) => fs.read(path),
    fileSize: (path) => fs.size(path),
    fileHash: (path) => fs.hash(path),
    readFileRange: (path, offset, length) => fs.readRange(path, offset, length),
    removeFile: (path) => fs.remove(path),

    // Removes what a sync that was cut off left behind.
    async clearDownloads() {
      for (const name of await fs.list(`${base}/downloads`)) await fs.remove(`${base}/downloads/${name}`)
    },
  }
}
