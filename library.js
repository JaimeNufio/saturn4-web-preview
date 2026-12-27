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
export const HEADER_BYTES = TOTALS + 24

export function readGoo(b) {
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
    layers: layers > 0 && layers < 1e6 ? layers : null,
    seconds: seconds > 0 && seconds < 3e6 ? seconds : null,
    ml: volume > 0 && volume < 1e7 ? Math.round((volume > 2000 ? volume / 1000 : volume) * 10) / 10 : null, // slicers write mm3 or ml
    preview: seen ? png(BIG, BIG, rgb) : null,
  }
}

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
    this.dir = dir; this.log = log; this.files = {}; this.prints = {}; this.started = false
    fs.mkdirSync(path.join(dir, 'thumbs'), { recursive: true })
    fs.accessSync(dir, fs.constants.W_OK)
    try {
      const saved = JSON.parse(fs.readFileSync(path.join(dir, 'library.json'), 'utf8'))
      this.files = saved.files || {}; this.prints = saved.prints || {}; this.started = !!saved.started
    } catch (e) { if (e.code !== 'ENOENT') log('library could not be read, starting a new one:', e.message) }
  }
  save() {
    this.timer ??= setTimeout(() => { this.timer = null; this.flush() }, 500)
  }
  flush() {
    clearTimeout(this.timer); this.timer = null
    const to = path.join(this.dir, 'library.json')
    try { fs.writeFileSync(to + '.new', JSON.stringify({ started: this.started, files: this.files, prints: this.prints })); fs.renameSync(to + '.new', to) } catch (e) { this.log('library could not be saved:', e.message) }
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
