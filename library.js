// What the printer can't tell us about its files: size, date added, resin, print time and a preview.
// Read from each file as it passes through VatWatch, and kept in DATA_DIR.
import fs from 'node:fs'
import path from 'node:path'
import zlib from 'node:zlib'
import crypto from 'node:crypto'

// ---- .goo header (big endian): text fields, two RGB565 previews, then the slicing settings
const SMALL = 116, BIG = 290
const TEXT = 4 + 8 + 32 + 24 + 24 + 32 + 32 + 32 + 2 + 2 + 2
const PREVIEW = TEXT + SMALL * SMALL * 2 + 2
const SETTINGS = PREVIEW + BIG * BIG * 2 + 2
const TOTALS = SETTINGS + 136 // print time, volume, weight, price, currency
const HEADER_BYTES = TOTALS + 24

function readGoo(b) {
  if (b.length < HEADER_BYTES || b.subarray(4, 12).toString('hex') !== '07000000444c5000') return null
  const layers = b.readUInt32BE(SETTINGS), seconds = b.readUInt32BE(TOTALS), volume = b.readFloatBE(TOTALS + 4)
  const rgb = Buffer.alloc(BIG * BIG * 3)
  let seen = false
  for (let i = 0; i < BIG * BIG; i++) {
    const v = b.readUInt16BE(PREVIEW + i * 2)
    if (v) seen = true
    rgb[i * 3] = (v >> 11) * 255 / 31; rgb[i * 3 + 1] = (v >> 5 & 63) * 255 / 63; rgb[i * 3 + 2] = (v & 31) * 255 / 31
  }
  return {
    layers: within(layers, 1e6), seconds: within(seconds, 3e6),
    ml: tenth(within(volume > 2000 ? volume / 1000 : volume, 1e4)), // slicers write mm3 or ml
    preview: seen ? png(BIG, BIG, rgb) : null,
  }
}

// ---- .ctb (little endian): a short header that points at everything else, so it is read in pieces.
// Versions 2 to 5 share a plain header. The encrypted kind keeps the same fields in a block locked with a key
// that VatWatch doesn't ship: it is pasted into Settings. Layout from sc-sla-formats (Apache-2.0) and UVtools; no code is copied from either.
const CTB_PLAIN = [0x12fd0086, 0x12fd0106], CTB_LOCKED = 0x12fd0107
export const isCtbKey = k => typeof k === 'string' && /^[0-9a-f]{64}$/i.test(k)
const MAX_SIDE = 2048 // real previews are a few hundred pixels wide

async function readCtb(read, key) {
  const head = await read(0, 48), version = head?.readUInt32LE(head.readUInt32LE(0) === CTB_LOCKED ? 16 : 4)
  if (!head || version < 2 || version > 5) return null
  let layers, seconds, volume, previews
  if (head.readUInt32LE(0) === CTB_LOCKED) {
    if (!isCtbKey(key)) return null
    const block = head.readUInt32LE(4) >= 112 && await read(head.readUInt32LE(8), 112) // the rest of the block isn't needed
    if (!block) return null
    // The starting vector only affects the first 16 bytes, which hold nothing used here, so any will do.
    const aes = crypto.createDecipheriv('aes-256-cbc', Buffer.from(key, 'hex'), Buffer.alloc(16)).setAutoPadding(false)
    const b = Buffer.concat([aes.update(block), aes.final()])
    layers = b.readUInt32LE(64); previews = [b.readUInt32LE(68), b.readUInt32LE(72)]; seconds = b.readUInt32LE(76); volume = b.readFloatLE(104)
  } else {
    const b = await read(0, 112)
    if (!b) return null
    layers = b.readUInt32LE(68); previews = [b.readUInt32LE(60), b.readUInt32LE(72)]; seconds = b.readUInt32LE(76)
    volume = (b.readUInt32LE(84) && await read(b.readUInt32LE(84), 24))?.readFloatLE(20)
  }
  if (!within(layers, 1e6)) return null // damaged or the wrong key, so nothing else in it can be trusted
  let preview = null
  for (const at of previews) preview ??= at ? await ctbPreview(read, at) : null // large one first
  return { layers, seconds: within(seconds, 3e6), ml: tenth(within(volume, 1e4)), preview }
}

// Pixels are RGB565 with green's lowest bit marking a repeat, whose count follows in 12 bits.
async function ctbPreview(read, at) {
  const b = await read(at, 16)
  if (!b) return null
  const w = b.readUInt32LE(0), h = b.readUInt32LE(4), length = b.readUInt32LE(12)
  if (!w || !h || w > MAX_SIDE || h > MAX_SIDE || length > w * h * 4) return null
  const data = await read(b.readUInt32LE(8), length)
  if (!data) return null
  const rgb = Buffer.alloc(w * h * 3)
  let to = 0, seen = false
  for (let i = 0; i + 1 < length && to < rgb.length; i += 2) {
    const v = data.readUInt16LE(i)
    let n = 1
    if (v & 32) { i += 2; if (i + 1 >= length) return null; n += data.readUInt16LE(i) & 0xfff }
    if (v & ~32) seen = true
    const r = (v >> 11) * 255 / 31, g = (v >> 6 & 31) * 255 / 31, bl = (v & 31) * 255 / 31
    for (; n && to < rgb.length; n--) { rgb[to++] = r; rgb[to++] = g; rgb[to++] = bl }
  }
  return seen && to === rgb.length ? png(w, h, rgb) : null
}

// ---- either kind, told apart by content. Uploads are untrusted: read() gives null for anything outside the file.
export async function readDetails(fh, size, ctbKey) {
  const read = async (at, length) => {
    if (at + length > size) return null
    const b = Buffer.alloc(length)
    return (await fh.read(b, 0, length, at)).bytesRead === length ? b : null
  }
  const magic = (await read(0, 4))?.readUInt32LE(0)
  if (magic === CTB_LOCKED || CTB_PLAIN.includes(magic)) return readCtb(read, ctbKey)
  const head = await read(0, HEADER_BYTES)
  return head && readGoo(head)
}

const within = (n, max) => n > 0 && n < max ? n : null
const tenth = n => n && Math.round(n * 10) / 10

function png(w, h, rgb) {
  const chunk = (type, data) => {
    const body = Buffer.concat([Buffer.from(type), data]), out = Buffer.alloc(body.length + 8)
    out.writeUInt32BE(data.length, 0); body.copy(out, 4); out.writeUInt32BE(zlib.crc32(body), body.length + 4)
    return out
  }
  const head = Buffer.alloc(13)
  head.writeUInt32BE(w, 0); head.writeUInt32BE(h, 4); head[8] = 8; head[9] = 2
  const rows = Buffer.alloc((w * 3 + 1) * h)
  for (let y = 0; y < h; y++) rgb.copy(rows, y * (w * 3 + 1) + 1, y * w * 3, (y + 1) * w * 3)
  return Buffer.concat([Buffer.from('89504e470d0a1a0a', 'hex'), chunk('IHDR', head), chunk('IDAT', zlib.deflateSync(rows)), chunk('IEND', Buffer.alloc(0))])
}

// ---- small store on disk
export class Library {
  constructor(dir, log) {
    this.dir = dir; this.log = log; this.files = {}; this.prints = {}; this.started = false; this.ctbKey = ''
    fs.mkdirSync(path.join(dir, 'thumbs'), { recursive: true })
    fs.accessSync(dir, fs.constants.W_OK)
    try {
      const saved = JSON.parse(fs.readFileSync(path.join(dir, 'library.json'), 'utf8'))
      this.files = saved.files || {}; this.prints = saved.prints || {}; this.started = !!saved.started; this.ctbKey = isCtbKey(saved.ctbKey) ? saved.ctbKey : ''
    } catch (e) { if (e.code !== 'ENOENT') log('library could not be read, starting a new one:', e.message) }
  }
  save() {
    this.timer ??= setTimeout(() => { this.timer = null; this.flush() }, 500)
  }
  flush() {
    clearTimeout(this.timer); this.timer = null
    const to = path.join(this.dir, 'library.json')
    try { fs.writeFileSync(to + '.new', JSON.stringify({ started: this.started, ctbKey: this.ctbKey, files: this.files, prints: this.prints })); fs.renameSync(to + '.new', to) } catch (e) { this.log('library could not be saved:', e.message) }
  }
  thumb(key) { return path.join(this.dir, 'thumbs', crypto.createHash('sha1').update(key).digest('hex') + '.png') }
  get(file) { return Object.hasOwn(this.files, file) ? this.files[file] : null }
  add(file, info, preview) {
    this.files[file] = info
    const t = this.thumb(file)
    try { preview ? fs.writeFileSync(t, preview) : fs.rmSync(t, { force: true }) } catch (e) { this.log('preview could not be saved:', e.message) }
    info.preview = !!preview && fs.existsSync(t)
    this.save()
  }
  remove(file) { if (this.get(file)) { delete this.files[file]; fs.rmSync(this.thumb(file), { force: true }); this.save() } }
  // Files that show up later, sent by a slicer for example, get the time they were first seen.
  sync(paths, now = Date.now()) {
    const here = new Set(paths)
    let changed = !this.started
    for (const p of here) if (!this.get(p)) { this.files[p] = { added: this.started ? now : null }; changed = true }
    for (const [p, f] of Object.entries(this.files)) if (p.startsWith('/local/') && !here.has(p) && !(now - f.added < 600000)) { this.remove(p); changed = true }
    this.started = true
    if (changed) this.save()
  }
}
