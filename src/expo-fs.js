import { Directory, File } from "expo-file-system"
import { sha256Chunks } from "./sha256-chunks.js"

// A file up to this size is hashed whole, natively; a larger one a chunk at a time, so that no
// large file is ever in memory.
const HASH_WHOLE = 8 * 1024 * 1024
const HASH_CHUNK = 256 * 1024

// The client's file adapter on Expo (see client-storage.js). Paths are file:// URIs.
export function createExpoFs(randomId, sha256) {
  return {
    async read(path) {
      const file = new File(path)
      return file.exists ? file.bytes() : null
    },

    async write(path, contents) {
      const temporary = new File(`${path}.${randomId()}.tmp`)
      temporary.create({ intermediates: true, overwrite: true })
      temporary.write(contents)
      const destination = new File(path)
      if (destination.exists) destination.delete()
      temporary.move(destination)
    },

    async create(path) {
      const file = new File(path)
      file.create({ intermediates: true, overwrite: true })
      const handle = file.open()
      return { write: async (bytes) => handle.writeBytes(bytes), close: async () => handle.close() }
    },

    async size(path) {
      return new File(path).size
    },

    async hash(path) {
      const file = new File(path)
      if (file.size <= HASH_WHOLE) return sha256(await file.bytes())
      const hash = sha256Chunks()
      const handle = file.open()
      try {
        for (let left = file.size; left > 0;) {
          const bytes = handle.readBytes(Math.min(left, HASH_CHUNK))
          if (bytes.byteLength === 0) throw new Error("file ended early")
          hash.update(bytes)
          left -= bytes.byteLength
          // Let the app draw and answer touches between chunks.
          await new Promise((resolve) => setTimeout(resolve, 0))
        }
        return hash.digest()
      } finally {
        handle.close()
      }
    },

    // `length` bytes from `offset` (fewer at the file's end), without reading the rest.
    async readRange(path, offset, length) {
      const handle = new File(path).open()
      try {
        handle.offset = offset
        return handle.readBytes(length)
      } finally {
        handle.close()
      }
    },

    async list(path) {
      const directory = new Directory(path)
      if (!directory.exists) return []
      return directory.list().map((entry) => entry.name).filter((name) => !name.endsWith(".tmp")).sort()
    },

    async remove(path) {
      const file = new File(path)
      if (file.exists) file.delete()
    },
  }
}
