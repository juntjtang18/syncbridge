import { randomUUID } from "node:crypto"
import { createReadStream } from "node:fs"
import { mkdir, open, readdir, readFile, rename, rm, stat, writeFile } from "node:fs/promises"
import path from "node:path"
import { hashOf } from "./hash-stream.js"

// The client's file adapter on Node (see client-storage.js).
export const nodeFs = {
  async read(file) {
    try {
      return new Uint8Array(await readFile(file))
    } catch (error) {
      if (error.code === "ENOENT") return null
      throw error
    }
  },

  async write(file, contents) {
    await mkdir(path.dirname(file), { recursive: true })
    const temporary = `${file}.${randomUUID()}.tmp`
    await writeFile(temporary, contents)
    await rename(temporary, file)
  },

  async create(file) {
    await mkdir(path.dirname(file), { recursive: true })
    const handle = await open(file, "w")
    return { write: (bytes) => handle.appendFile(bytes), close: () => handle.close() }
  },

  async size(file) {
    return (await stat(file)).size
  },

  async hash(file) {
    return (await hashOf(createReadStream(file))).hash
  },

  async list(directory) {
    try {
      return (await readdir(directory)).filter((name) => !name.endsWith(".tmp")).sort()
    } catch (error) {
      if (error.code === "ENOENT") return []
      throw error
    }
  },

  remove(file) {
    return rm(file, { force: true })
  },
}
