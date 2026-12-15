import { closeSync, fstatSync, mkdirSync, openSync, readFileSync, readSync, rmSync, statSync, writeFileSync, writeSync, existsSync } from "node:fs"
import { mkdtemp, writeFile } from "node:fs/promises"
import { tmpdir } from "node:os"
import path from "node:path"
import assert from "node:assert/strict"
import { register } from "node:module"
import test from "node:test"
import { sha256 } from "../src/contracts.js"

// expo-file-system's File over the Node file system, as far as the adapter uses it: a FileHandle reads from
// `offset`, which each read moves on, as Expo's does.
class File {
  constructor(uri) { this.uri = uri }
  get exists() { return existsSync(this.uri) }
  get size() { return statSync(this.uri).size }
  async bytes() { return new Uint8Array(readFileSync(this.uri)) }
  create() { mkdirSync(path.dirname(this.uri), { recursive: true }); writeFileSync(this.uri, "") }
  write(contents) { writeFileSync(this.uri, contents) }
  delete() { rmSync(this.uri, { force: true }) }
  open() {
    const fd = openSync(this.uri, "r+")
    let position = 0
    return {
      get offset() { return position },
      set offset(value) { position = value ?? 0 },
      get size() { return fstatSync(fd).size },
      readBytes(length) {
        const buffer = Buffer.alloc(length)
        const read = readSync(fd, buffer, 0, length, position)
        position += read
        return new Uint8Array(buffer.subarray(0, read))
      },
      writeBytes(bytes) { position += writeSync(fd, bytes, 0, bytes.byteLength, position) },
      close() { closeSync(fd) },
    }
  }
}
// expo-file-system is not installed here: a resolve hook points it at this File.
globalThis.__syncbridgeTestExpoFile = File
const stub = "export const File = globalThis.__syncbridgeTestExpoFile; export class Directory {}"
register(`data:text/javascript,${encodeURIComponent(`export async function resolve(specifier, context, next) {
  return specifier === "expo-file-system" ? { url: ${JSON.stringify(`data:text/javascript,${encodeURIComponent(stub)}`)}, shortCircuit: true } : next(specifier, context)
}`)}`)
const { createExpoFs } = await import("../src/expo-fs.js")

test("Expo's readRange reads a part from its offset, fewer bytes at the end, and nothing past it", async (t) => {
  const dir = await mkdtemp(path.join(tmpdir(), "syncbridge-expo-"))
  t.after(() => rmSync(dir, { recursive: true, force: true }))
  const file = path.join(dir, "v.mov")
  await writeFile(file, "0123456789")
  const fs = createExpoFs(() => "id", sha256)
  const text = async (offset, length) => Buffer.from(await fs.readRange(file, offset, length)).toString()
  assert.equal(await text(0, 4), "0123")
  assert.equal(await text(4, 4), "4567")
  assert.equal(await text(8, 4), "89")
  assert.equal(await text(10, 4), "")
})

test("Expo's hash of a file larger than one whole read is taken a chunk at a time and matches the whole", async (t) => {
  const dir = await mkdtemp(path.join(tmpdir(), "syncbridge-expo-"))
  t.after(() => rmSync(dir, { recursive: true, force: true }))
  const file = path.join(dir, "big.mov")
  const bytes = Buffer.alloc(9 * 1024 * 1024, 7)
  await writeFile(file, bytes)
  const fs = createExpoFs(() => "id", sha256)
  assert.equal(await fs.hash(file), await sha256(new Uint8Array(bytes)))
})
