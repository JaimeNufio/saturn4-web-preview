// File details from small made-up files. Run: npm test
import test from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import zlib from 'node:zlib'
import crypto from 'node:crypto'
import { readDetails } from '../library.js'

const KEY = crypto.randomBytes(32), IV = crypto.randomBytes(16) // stand-ins, not the real key

const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'vatwatch-test-'))
test.after(() => fs.rmSync(dir, { recursive: true, force: true }))
async function details(bytes, key = KEY.toString('hex')) {
  const file = path.join(dir, 'f')
  fs.writeFileSync(file, bytes)
  const fh = await fs.promises.open(file, 'r')
  try { return await readDetails(fh, bytes.length, key) } finally { await fh.close() }
}

// 4x2 picture: red, then five blue as one run, then two green
const PICTURE = [0xf800, 0x001f | 32, 0x3000 | 4, 0x07c0, 0x07c0]
const PIXELS = [[255, 0, 0], ...Array(5).fill([0, 0, 255]), [0, 255, 0], [0, 255, 0]]
function pixels(png) {
  assert.equal(png.readUInt32BE(16), 4); assert.equal(png.readUInt32BE(20), 2)
  const raw = zlib.inflateSync(png.subarray(41, 41 + png.readUInt32BE(33))), out = []
  for (let y = 0; y < 2; y++) for (let x = 0; x < 4; x++) out.push([...raw.subarray(y * 13 + 1 + x * 3, y * 13 + 4 + x * 3)])
  return out
}

// Header, print settings at 400, preview record at 500, its pixels at 600
function plain(magic, version) {
  const b = Buffer.alloc(700)
  b.writeUInt32LE(magic, 0); b.writeUInt32LE(version, 4); b.writeUInt32LE(500, 60); b.writeUInt32LE(1234, 68)
  b.writeUInt32LE(5400, 76); b.writeUInt32LE(400, 84); b.writeUInt32LE(60, 88); b.writeFloatLE(42.34, 420)
  picture(b); return b
}
function picture(b) {
  b.writeUInt32LE(4, 500); b.writeUInt32LE(2, 504); b.writeUInt32LE(600, 508); b.writeUInt32LE(PICTURE.length * 2, 512)
  PICTURE.forEach((v, i) => b.writeUInt16LE(v, 600 + i * 2))
}
function locked(change = () => {}) {
  const b = Buffer.alloc(700), s = Buffer.alloc(288)
  b.writeUInt32LE(0x12fd0107, 0); b.writeUInt32LE(288, 4); b.writeUInt32LE(48, 8); b.writeUInt32LE(5, 16)
  s.writeUInt32LE(1234, 64); s.writeUInt32LE(500, 68); s.writeUInt32LE(5400, 76); s.writeFloatLE(42.34, 104)
  change(s)
  const aes = crypto.createCipheriv('aes-256-cbc', KEY, IV).setAutoPadding(false)
  aes.update(s).copy(b, 48); picture(b); return b
}
function goo() {
  const b = Buffer.alloc(195477), settings = 194 + 116 * 116 * 2 + 2 + 290 * 290 * 2 + 2
  Buffer.from('07000000444c5000', 'hex').copy(b, 4)
  b.writeUInt16BE(0xf800, 194 + 116 * 116 * 2 + 2); b.writeUInt32BE(1234, settings); b.writeUInt32BE(5400, settings + 136); b.writeFloatBE(42340, settings + 140)
  return b
}
const expected = { layers: 1234, seconds: 5400, ml: 42.3 }

for (const [name, file] of [['v2', plain(0x12fd0086, 2)], ['v3', plain(0x12fd0086, 3)], ['v4', plain(0x12fd0106, 4)], ['v5', plain(0x12fd0106, 5)], ['encrypted v5', locked()]]) {
  test(`.ctb ${name}`, async () => {
    const { preview, ...rest } = await details(file)
    assert.deepEqual(rest, expected); assert.deepEqual(pixels(preview), PIXELS)
  })
}
test('.goo', async () => {
  const { preview, ...rest } = await details(goo())
  assert.deepEqual(rest, expected); assert.equal(preview.readUInt32BE(16), 290)
})
test('uses the small preview when the large one is damaged', async () => {
  const b = plain(0x12fd0086, 3)
  b.writeUInt32LE(0xfffffff0, 60); b.writeUInt32LE(500, 72)
  assert.deepEqual(pixels((await details(b)).preview), PIXELS)
})
test('damaged previews are left out, the rest is kept', async () => {
  for (const [at, v] of [[60, 0xffffffff], [500, 0], [500, 0xffffffff], [500, 5], [504, 2049], [508, 0xffffffff], [512, 0xffffffff], [512, 101], [512, 4], [512, 0]]) {
    const b = plain(0x12fd0106, 4); b.writeUInt32LE(v, at)
    assert.deepEqual(await details(b), { ...expected, preview: null }, `${v} at ${at}`)
  }
})
test('impossible numbers are left blank', async () => {
  const b = plain(0x12fd0106, 4)
  b.writeUInt32LE(0xffffffff, 76); b.writeFloatLE(NaN, 420)
  const { preview, ...rest } = await details(b)
  assert.deepEqual(rest, { layers: 1234, seconds: null, ml: null }); assert.ok(preview)
  b.writeUInt32LE(0xffffffff, 84)
  assert.equal((await details(b)).ml, null)
})
test('an encrypted file without a usable key gives nothing', async () => {
  for (const key of ['', undefined, 'nonsense', KEY.toString('hex').slice(2)]) assert.equal(await details(locked(), key ?? null), null)
})
test('unknown and damaged files give nothing', async () => {
  const offset = locked(); offset.writeUInt32LE(0xffffffff, 8)
  const small = locked(); small.writeUInt32LE(16, 4)
  for (const b of [Buffer.from('x'), Buffer.alloc(300000), plain(0x12fd0086, 9), plain(0xff220810, 4), offset, small, locked(s => s.writeUInt32LE(0xffffffff, 64))]) assert.equal(await details(b), null)
})
test('a file cut short or scrambled anywhere never throws', async () => {
  for (const whole of [plain(0x12fd0086, 3), locked()]) {
    for (let n = 0; n < whole.length; n++) await details(whole.subarray(0, n))
    for (let i = 0; i < 3000; i++) { const b = Buffer.from(whole); for (let k = 0; k < 4; k++) b[crypto.randomInt(4, b.length)] = crypto.randomInt(256); await details(b) }
  }
})
