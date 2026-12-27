// VatWatch: a small bridge between an SDCP v3 resin printer and a web page / widgets.
// No npm dependencies. Needs Node 22+ (built-in WebSocket) and ffmpeg for the camera.
import http from 'node:http'
import dgram from 'node:dgram'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import crypto from 'node:crypto'
import { spawn } from 'node:child_process'
import { pipeline } from 'node:stream/promises'
import { Readable, Transform } from 'node:stream'
import { fileURLToPath } from 'node:url'

const env = process.env
const IP = (env.PRINTER_IP || '').trim()
const PORT = Number(env.PORT || 8484)
const API_KEY = env.API_KEY || ''
const FPS = Math.min(15, Math.max(1, Number(env.CAMERA_FPS) || 5))
const WIDTH = Math.min(1920, Math.max(160, Number(env.CAMERA_WIDTH) || 960))
const MAX_BYTES = (Number(env.MAX_UPLOAD_MB) || 2048) * 1048576
const CAMERA_FROM_LAYER = 3 // opening the feed earlier can wedge it on this printer family
const PUBLIC = path.join(path.dirname(fileURLToPath(import.meta.url)), 'public')
const TMP = fs.mkdtempSync(path.join(os.tmpdir(), 'vatwatch-'))

if (!/^\d{1,3}(\.\d{1,3}){3}$/.test(IP)) {
  console.error('Set PRINTER_IP to the printer\'s IPv4 address.')
  process.exit(1)
}
const sleep = ms => new Promise(r => setTimeout(r, ms))
const log = (...a) => console.log(new Date().toISOString(), ...a)
class HttpError extends Error { constructor(code, msg) { super(msg); this.code = code } }

// ---------------------------------------------------------------- printer link
const MACHINE = { 0: 'idle', 1: 'printing', 2: 'receiving file', 3: 'exposure test', 4: 'self-test' }
const PHASE = { 0: 'idle', 1: 'homing', 2: 'lowering', 3: 'exposing', 4: 'lifting', 5: 'pausing', 6: 'paused', 7: 'stopping', 8: 'stopped', 9: 'complete', 10: 'checking file' }
const START_ACK = { 1: 'printer is busy', 2: 'file not found', 3: 'file failed its checksum', 4: 'file could not be read', 5: 'wrong resolution for this printer', 6: 'unknown file format', 7: 'sliced for a different printer' }
const PRINT_ERR = { 1: 'file failed its checksum', 2: 'file could not be read', 3: 'wrong resolution', 4: 'wrong file format', 5: 'sliced for a different printer' }

let ws = null, ident = null, online = false, lastSeen = 0, rawStatus = {}, attrs = {}
let upload = null // { name, phase, percent, error }
const waiting = new Map()

function identify() {
  return new Promise((resolve, reject) => {
    const s = dgram.createSocket('udp4')
    const done = (err, v) => { clearTimeout(t); try { s.close() } catch {} err ? reject(err) : resolve(v) }
    const t = setTimeout(() => done(new Error('no answer on UDP 3000')), 3000)
    s.on('error', e => done(e))
    s.on('message', m => {
      try {
        const j = JSON.parse(m), d = j.Data?.Attributes || j.Data || {}
        const board = d.MainboardID || j.Data?.MainboardID
        if (j.Id && board) done(null, { id: j.Id, board, name: d.Name || d.MachineName, model: d.MachineName, proto: d.ProtocolVersion })
      } catch {}
    })
    s.send('M99999', 3000, IP, e => e && done(e))
  })
}

async function connectLoop() {
  let delay = 3000
  for (;;) {
    try {
      ident = await identify()
      if (ident.proto && !/^V3/i.test(ident.proto)) throw new Error(`printer speaks SDCP ${ident.proto}, V3 is required`)
      await session()
      delay = 3000
    } catch (e) { log('printer link:', e.message) }
    if (online) { online = false; push() }
    await sleep(delay)
    delay = Math.min(30000, delay * 1.6)
  }
}

function session() {
  return new Promise((resolve, reject) => {
    const sock = new WebSocket(`ws://${IP}:3030/websocket`)
    const timers = []
    let settled = false
    const finish = err => {
      if (settled) return
      settled = true
      timers.forEach(clearInterval)
      if (ws === sock) ws = null
      for (const w of waiting.values()) w.reject(new HttpError(503, 'printer disconnected'))
      waiting.clear()
      try { sock.close() } catch {}
      err ? reject(err) : resolve()
    }
    const opening = setTimeout(() => finish(new Error('websocket timed out')), 8000)
    timers.push(opening)
    sock.onerror = () => finish(new Error('websocket error'))
    sock.onclose = () => finish()
    sock.onmessage = ev => { lastSeen = Date.now(); onMessage(String(ev.data)) }
    sock.onopen = () => {
      clearTimeout(opening)
      ws = sock; online = true; lastSeen = Date.now()
      log(`connected to ${ident.name || IP}`)
      const quiet = p => p.catch(() => {})
      quiet(command(1)); quiet(command(0))
      let n = 0
      timers.push(setInterval(() => {
        if (Date.now() - lastSeen > 45000) return finish(new Error('printer went quiet'))
        n++
        if (n % 4 === 0) sock.send('ping')
        if (summary().printing || n % 3 === 0) quiet(command(0))
        if (n % 12 === 0) quiet(command(1))
      }, 5000))
      push()
    }
  })
}

function onMessage(text) {
  let m
  try { m = JSON.parse(text) } catch { return }
  const topic = m.Topic || ''
  if (topic.startsWith('sdcp/response/')) {
    const w = waiting.get(m.Data?.RequestID)
    if (w) w.resolve(m.Data.Data || {})
  } else if (topic.startsWith('sdcp/status/')) {
    rawStatus = m.Status || m.Data?.Status || rawStatus
    camera.guard(); push()
  } else if (topic.startsWith('sdcp/attributes/')) {
    attrs = m.Attributes || m.Data?.Attributes || attrs
    push()
  }
}

function command(cmd, data = {}, ms = 8000) {
  if (!ws || ws.readyState !== 1) return Promise.reject(new HttpError(503, 'printer is offline'))
  const id = crypto.randomBytes(16).toString('hex')
  return new Promise((resolve, reject) => {
    const end = fn => v => { clearTimeout(t); waiting.delete(id); fn(v) }
    const t = setTimeout(() => end(reject)(new HttpError(504, 'printer did not answer')), ms)
    waiting.set(id, { resolve: end(resolve), reject: end(reject) })
    ws.send(JSON.stringify({
      Id: ident.id,
      Data: { Cmd: cmd, Data: data, RequestID: id, MainboardID: ident.board, TimeStamp: Math.floor(Date.now() / 1000), From: 0 },
      Topic: `sdcp/request/${ident.board}`,
    }))
  })
}

// ---------------------------------------------------------------- flat status, the shape widgets rely on
function summary() {
  const s = rawStatus, p = s.PrintInfo || {}
  const machine = [].concat(s.CurrentStatus ?? 0)
  const printing = online && machine.includes(1)
  const phase = PHASE[p.Status] || 'unknown'
  let state = 'offline'
  if (online) {
    if (printing) state = [5, 6].includes(p.Status) ? 'paused' : 'printing'
    else if (machine.some(x => x > 1)) state = MACHINE[machine.find(x => x > 1)] || 'busy'
    else state = p.Status === 9 ? 'complete' : 'idle'
  }
  const total = p.TotalLayer || 0, layer = p.CurrentLayer || 0
  const elapsed = Math.round((p.CurrentTicks || 0) / 1000), whole = Math.round((p.TotalTicks || 0) / 1000)
  const active = printing || state === 'complete'
  const remaining = printing ? Math.max(0, whole - elapsed) : 0
  const num = v => (typeof v === 'number' && v > -50 ? Math.round(v * 10) / 10 : null)
  return {
    online, state, printing,
    phase: printing ? phase : null,
    printer: attrs.Name || ident?.name || 'Resin printer',
    model: attrs.MachineName || ident?.model || null,
    firmware: attrs.FirmwareVersion || null,
    file: active ? path.posix.basename(p.Filename || '') || null : null,
    layer: active ? layer : 0, layers: active ? total : 0,
    percent: state === 'complete' ? 100 : printing && total ? Math.min(100, Math.round(1000 * layer / total) / 10) : 0,
    elapsedSeconds: active ? elapsed : 0, remainingSeconds: remaining,
    finishesAt: printing && whole ? new Date(Date.now() + remaining * 1000).toISOString() : null,
    error: PRINT_ERR[p.ErrorNumber] || null,
    uvLedC: num(s.TempOfUVLED), chamberC: num(s.TempOfBox), chamberTargetC: num(s.TempTargetBox),
    filmUses: s.ReleaseFilm ?? null, filmLife: attrs.ReleaseFilmMax || null,
    timelapse: s.TimeLapseStatus === 1,
    camera: camera.available(),
    upload,
  }
}

const listeners = new Set()
let pushTimer = null
function push() { // at most 4 updates a second
  pushTimer ??= setTimeout(() => {
    pushTimer = null
    const line = `data: ${JSON.stringify(summary())}\n\n`
    for (const r of listeners) r.write(line)
  }, 250)
}
setInterval(() => { for (const r of listeners) r.write(': keep-alive\n\n') }, 25000).unref()

// ---------------------------------------------------------------- camera: one upstream session shared by every viewer
const camera = {
  proc: null, starting: null, stopping: null, viewers: new Set(), frame: null, frameAt: 0, idle: null,

  blocked() {
    if (!online) return 'printer is offline'
    if (env.CAMERA === 'off') return 'camera is turned off in the settings'
    if (attrs.CameraStatus === 0) return 'printer reports no camera'
    const p = rawStatus.PrintInfo || {}
    if ([].concat(rawStatus.CurrentStatus ?? 0).includes(1) && (p.CurrentLayer || 0) < CAMERA_FROM_LAYER) return `camera opens at layer ${CAMERA_FROM_LAYER}`
    const used = attrs.NumberOfVideoStreamConnected, max = attrs.MaximumVideoStreamAllowed
    if (!this.proc && !this.starting && max && used >= max) return 'all camera slots on the printer are in use; close other viewers or power-cycle it'
    return null
  },
  available() { const why = this.blocked(); return { ready: !why, reason: why, live: !!this.proc } },
  guard() { if (this.proc && this.blocked()) this.stop() },

  async start() {
    if (this.stopping) await this.stopping
    if (this.proc) return
    return this.starting ??= (async () => {
      let url = env.CAMERA_URL
      if (!url) {
        const r = await command(386, { Enable: 1 })
        if (r.Ack) throw new HttpError(503, r.Ack === 1 ? 'all camera slots on the printer are in use' : r.Ack === 2 ? 'printer reports no camera' : 'camera refused to start')
        url = r.VideoUrl || `rtsp://${IP}:554/video`
        if (!/^rtsp:\/\//i.test(url)) url = 'rtsp://' + url
        if (new URL(url).hostname !== IP) throw new HttpError(502, 'printer returned an unexpected camera address')
      }
      const input = /^rtsp:/i.test(url) ? ['-rtsp_transport', 'tcp', '-i', url] : ['-re', '-stream_loop', '-1', '-i', url]
      const proc = spawn('ffmpeg', ['-hide_banner', '-loglevel', 'error', '-nostdin', ...input, '-an', '-vf', `fps=${FPS},scale=${WIDTH}:-2`, '-c:v', 'mjpeg', '-q:v', '6', '-f', 'image2pipe', 'pipe:1'], { stdio: ['ignore', 'pipe', 'pipe'] })
      let buf = Buffer.alloc(0)
      proc.stdout.on('data', d => {
        buf = Buffer.concat([buf, d])
        for (let end; (end = buf.indexOf(Buffer.from([0xff, 0xd9]))) !== -1;) {
          this.emit(buf.subarray(0, end + 2)); buf = buf.subarray(end + 2)
        }
        if (buf.length > 8e6) buf = Buffer.alloc(0)
      })
      proc.stderr.on('data', d => log('camera:', String(d).trim().slice(0, 300)))
      proc.on('error', e => log('camera:', e.message))
      proc.on('close', () => {
        if (this.proc === proc) this.proc = null
        for (const v of [...this.viewers]) v.end()
        push()
      })
      this.proc = proc
      push()
    })().finally(() => { this.starting = null })
  },
  emit(jpg) { this.frame = Buffer.from(jpg); this.frameAt = Date.now(); for (const v of this.viewers) v.frame(this.frame) },
  // SIGTERM lets ffmpeg close the RTSP session. SIGKILL would leak one of the printer's few slots until a power-cycle.
  stop() {
    const proc = this.proc
    if (!proc) return this.stopping || Promise.resolve()
    return this.stopping ??= new Promise(res => {
      const late = setTimeout(() => { log('camera did not close cleanly'); proc.kill('SIGKILL') }, 6000)
      proc.once('close', () => { clearTimeout(late); res() })
      proc.kill('SIGTERM')
    }).then(async () => { if (!env.CAMERA_URL) await command(386, { Enable: 0 }).catch(() => {}); command(1).catch(() => {}) }).finally(() => { this.stopping = null })
  },
  async add(viewer) {
    const why = this.blocked()
    if (why) throw new HttpError(409, why)
    clearTimeout(this.idle)
    this.viewers.add(viewer)
    try { await this.start() } catch (e) { this.remove(viewer); throw e }
  },
  remove(viewer) {
    this.viewers.delete(viewer)
    clearTimeout(this.idle)
    if (!this.viewers.size) this.idle = setTimeout(() => { if (!this.viewers.size) this.stop() }, 8000)
  },
  async snapshot() {
    if (this.frame && Date.now() - this.frameAt < 30000) return this.frame
    let viewer
    try {
      return await new Promise((resolve, reject) => {
        const t = setTimeout(() => reject(new HttpError(504, 'camera sent no picture')), 12000)
        const settle = fn => v => { clearTimeout(t); fn(v) }
        viewer = { frame: settle(resolve), end: () => settle(reject)(new HttpError(502, 'camera stopped')) }
        this.add(viewer).catch(settle(reject))
      })
    } finally { this.remove(viewer) }
  },
}

// ---------------------------------------------------------------- files and prints
const cleanName = n => path.basename(String(n || '').replaceAll('\\', '/')).replace(/[\x00-\x1f"<>|:*?]/g, '_').slice(0, 120)
const isPlate = n => /\.(goo|ctb)$/i.test(n)
const isPath = n => typeof n === 'string' && n.length < 400 && /^\/(local|usb)\/.+/.test(n) && !n.split('/').includes('..')

async function listFiles() {
  const out = []
  for (const place of ['local', 'usb']) {
    const r = await command(258, { Url: `/${place}` }).catch(e => { if (place === 'local') throw e; return {} })
    for (const f of r.FileList || []) if (f.type === 1) {
      const full = f.name.startsWith('/') ? f.name : `/${place}/${f.name}`
      out.push({ path: full, name: path.posix.basename(full), place })
    }
  }
  return out
}

async function startPrint(file) {
  if (!isPath(file) || !isPlate(file)) throw new HttpError(400, 'pick a .goo or .ctb file from the list')
  if (upload && !['done', 'failed'].includes(upload.phase)) throw new HttpError(409, 'wait for the upload to finish')
  if (!['idle', 'complete'].includes(summary().state)) throw new HttpError(409, `printer is ${summary().state}`)
  await camera.stop()
  for (let i = 0; ; i++) { // a file that has only just landed is refused as "busy" for a few seconds
    const r = await command(128, { Filename: file, StartLayer: 0 }, 15000)
    if (!r.Ack) return
    if (r.Ack !== 1 || i >= 5) throw new HttpError(409, START_ACK[r.Ack] || `printer refused (code ${r.Ack})`)
    await sleep(4000)
  }
}

async function receive(req, rawName) {
  const name = cleanName(rawName)
  if (!isPlate(name)) throw new HttpError(400, 'only .goo and .ctb files can be sent')
  if (!online) throw new HttpError(503, 'printer is offline')
  if (summary().printing) throw new HttpError(409, 'not while a print is running')
  if (upload && !['done', 'failed'].includes(upload.phase)) throw new HttpError(409, 'another upload is running')
  if (Number(req.headers['content-length'] || 0) > MAX_BYTES) throw new HttpError(413, 'file is too large')
  const tmp = path.join(TMP, crypto.randomUUID())
  const md5 = crypto.createHash('md5')
  let size = 0
  upload = { name, phase: 'receiving', percent: 0, error: null }; push()
  try {
    await pipeline(req, new Transform({
      transform(c, _, cb) { size += c.length; if (size > MAX_BYTES) return cb(new HttpError(413, 'file is too large')); md5.update(c); cb(null, c) },
    }), fs.createWriteStream(tmp))
    if (!size) throw new HttpError(400, 'file is empty')
  } catch (e) {
    upload = { name, phase: 'failed', percent: 0, error: e instanceof HttpError ? e.message : 'upload was interrupted' }
    fs.rmSync(tmp, { force: true }); push(); throw e
  }
  forward(name, tmp, size, md5.digest('hex')).catch(e => {
    log('upload failed:', e.message)
    upload = { ...upload, phase: 'failed', error: e.message }
  }).finally(() => { fs.rmSync(tmp, { force: true }); push() })
  return { name, size }
}

async function forward(name, tmp, size, md5) {
  const CHUNK = 1048576, uuid = crypto.randomUUID().replaceAll('-', '')
  upload = { name, phase: 'sending', percent: 0, error: null }; push()
  const fh = await fs.promises.open(tmp, 'r')
  try {
    for (let off = 0; off < size;) {
      const buf = Buffer.alloc(Math.min(CHUNK, size - off))
      const { bytesRead } = await fh.read(buf, 0, buf.length, off)
      const form = new FormData()
      form.append('S-File-MD5', md5); form.append('Check', '1'); form.append('Offset', String(off))
      form.append('Uuid', uuid); form.append('TotalSize', String(size))
      form.append('File', new Blob([buf.subarray(0, bytesRead)]), name)
      const r = await fetch(`http://${IP}:3030/uploadFile/upload`, { method: 'POST', body: form, signal: AbortSignal.timeout(60000) })
      const body = await r.json().catch(() => ({}))
      if (!r.ok || body.success === false) throw new Error(`printer refused the file (${body.messages?.[0]?.message ?? r.status})`)
      off += bytesRead
      upload = { ...upload, percent: Math.floor(100 * off / size) }; push()
    }
  } finally { await fh.close() }
  upload = { ...upload, phase: 'checking' }; push()
  for (let i = 0; i < 40; i++) { // the printer verifies the file before listing it
    await sleep(1500)
    if ((await listFiles().catch(() => [])).some(f => f.place === 'local' && f.name === name)) { upload = { ...upload, phase: 'done' }; return }
  }
  throw new Error('sent, but the printer never listed the file')
}

async function history() {
  const ids = ((await command(320)).HistoryData || []).slice(0, 10)
  if (!ids.length) return []
  const r = await command(321, { Id: ids }, 12000)
  return (r.HistoryDetailList || []).map(h => ({
    id: h.TaskId, name: path.posix.basename(h.TaskName || ''), started: h.BeginTime || null, ended: h.EndTime || null,
    result: { 1: 'completed', 2: 'error', 3: 'stopped' }[h.TaskStatus] || 'unknown',
    layers: h.AlreadyPrintLayer ?? null, resinMl: h.CurrentLayerTalVolume ?? null,
    hasThumbnail: !!h.Thumbnail, hasTimelapse: h.TimeLapseVideoStatus === 1 && !!h.TimeLapseVideoUrl,
  }))
}

async function media(id, kind, res) {
  const h = (await command(321, { Id: [id] })).HistoryDetailList?.[0]
  let url = kind === 'thumbnail' ? h?.Thumbnail : h?.TimeLapseVideoUrl
  if (!url) throw new HttpError(404, 'not available')
  if (!/^https?:\/\//i.test(url)) url = `http://${url.startsWith(IP) ? url : `${IP}:3030/${url.replace(/^\/+/, '')}`}`
  if (new URL(url).hostname !== IP) throw new HttpError(502, 'printer returned an unexpected address')
  const r = await fetch(url, { redirect: 'error', signal: AbortSignal.timeout(120000) })
  if (!r.ok) throw new HttpError(502, `printer answered ${r.status}`)
  const type = kind === 'thumbnail' ? 'image/png' : 'video/mp4'
  res.writeHead(200, { 'content-type': type, 'x-content-type-options': 'nosniff', ...(kind === 'timelapse' && { 'content-disposition': `attachment; filename="timelapse-${id.slice(0, 8)}.mp4"` }) })
  await pipeline(Readable.fromWeb(r.body), res)
}

function metrics() {
  const s = summary(), g = (n, v, help) => v == null ? '' : `# HELP vatwatch_${n} ${help}\n# TYPE vatwatch_${n} gauge\nvatwatch_${n} ${Number(v)}\n`
  return g('online', s.online, 'Printer reachable') + g('printing', s.printing, 'Print running') + g('progress_percent', s.percent, 'Print progress') +
    g('layer', s.layer, 'Current layer') + g('layers', s.layers, 'Total layers') + g('remaining_seconds', s.remainingSeconds, 'Time left') +
    g('uv_led_celsius', s.uvLedC, 'UV LED temperature') + g('film_uses', s.filmUses, 'Release film use count')
}

// ---------------------------------------------------------------- web server
const json = (res, code, body, extra = {}) => { res.writeHead(code, { 'content-type': 'application/json', 'cache-control': 'no-store', ...extra }); res.end(JSON.stringify(body)) }
async function body(req) {
  let s = ''
  for await (const c of req) { s += c; if (s.length > 1e5) throw new HttpError(413, 'too large') }
  try { return JSON.parse(s || '{}') } catch { throw new HttpError(400, 'bad JSON') }
}
const sameKey = k => { const h = v => crypto.createHash('sha256').update(String(v || '')).digest(); return crypto.timingSafeEqual(h(k), h(API_KEY)) }
const PAGES = { '/': 'index.html', '/widget': 'widget.html' }

async function route(req, res) {
  const u = new URL(req.url, 'http://x'), p = u.pathname
  if (req.method === 'GET') {
    if (PAGES[p]) { res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache' }); return res.end(fs.readFileSync(path.join(PUBLIC, PAGES[p]))) }
    if (p === '/api/status') return json(res, 200, summary(), { 'access-control-allow-origin': '*' })
    if (p === '/api/events') {
      res.writeHead(200, { 'content-type': 'text/event-stream', 'cache-control': 'no-store', 'x-accel-buffering': 'no' })
      res.write(`data: ${JSON.stringify(summary())}\n\n`)
      listeners.add(res); return res.on('close', () => listeners.delete(res))
    }
    if (p === '/api/files') return json(res, 200, await listFiles())
    if (p === '/api/history') return json(res, 200, await history())
    const m = p.match(/^\/api\/history\/([\w-]{1,80})\/(thumbnail|timelapse)$/)
    if (m) return media(m[1], m[2], res)
    if (p === '/api/camera/snapshot.jpg') { const f = await camera.snapshot(); res.writeHead(200, { 'content-type': 'image/jpeg', 'cache-control': 'no-store', 'access-control-allow-origin': '*' }); return res.end(f) }
    if (p === '/api/camera/stream') {
      let open = false
      const viewer = {
        frame: f => {
          if (!open) { open = true; res.writeHead(200, { 'content-type': 'multipart/x-mixed-replace; boundary=frame', 'cache-control': 'no-store', 'x-accel-buffering': 'no' }) }
          if (res.writableLength > 1e6) return // slow viewer: drop frames, never queue them
          res.write(`--frame\r\ncontent-type: image/jpeg\r\ncontent-length: ${f.length}\r\n\r\n`); res.write(f); res.write('\r\n')
        },
        end: () => { if (!open) res.writeHead(502); res.end() },
      }
      res.on('close', () => camera.remove(viewer))
      return camera.add(viewer)
    }
    if (p === '/metrics') { res.writeHead(200, { 'content-type': 'text/plain; version=0.0.4' }); return res.end(metrics()) }
    if (p === '/healthz') return json(res, 200, { ok: true, printerOnline: online })
    if (p === '/api/auth') return json(res, 200, { required: !!API_KEY })
  }
  if (req.method === 'POST') {
    // A custom header cannot be sent by another website without a CORS preflight, which is never granted here.
    if (req.headers['x-vatwatch'] !== '1') throw new HttpError(403, 'missing X-VatWatch: 1 header')
    if (API_KEY && !sameKey(req.headers['x-api-key'])) throw new HttpError(401, 'wrong or missing API key')
    if (p === '/api/upload') return json(res, 202, await receive(req, u.searchParams.get('name')))
    const b = await body(req)
    if (p === '/api/print') { await startPrint(b.path); return json(res, 200, { ok: true }) }
    if (p === '/api/delete') {
      if (!isPath(b.path) || !isPlate(b.path)) throw new HttpError(400, 'pick a file from the list')
      if (summary().printing) throw new HttpError(409, 'not while a print is running')
      const r = await command(259, { FileList: [b.path], FolderList: [] })
      if (r.Ack) throw new HttpError(409, 'printer refused to delete it')
      if ((await listFiles()).some(f => f.path === b.path)) throw new HttpError(502, 'printer said yes, but the file is still there')
      return json(res, 200, { ok: true })
    }
    if (p === '/api/timelapse') {
      const r = await command(387, { Enable: b.enabled ? 1 : 0 })
      if (r.Ack) throw new HttpError(409, 'printer refused')
      command(0).catch(() => {}); return json(res, 200, { ok: true })
    }
    const cmd = { '/api/pause': 129, '/api/stop': 130, '/api/resume': 131 }[p]
    if (cmd) {
      if (!summary().printing) throw new HttpError(409, 'nothing is printing')
      const r = await command(cmd)
      if (r.Ack) throw new HttpError(409, 'printer refused')
      command(0).catch(() => {}); return json(res, 200, { ok: true })
    }
  }
  throw new HttpError(404, 'not found')
}

const server = http.createServer((req, res) => route(req, res).catch(e => {
  if (!(e instanceof HttpError)) log('error:', req.method, req.url.split('?')[0], e.message)
  if (res.headersSent) return res.destroy()
  json(res, e.code >= 400 && e.code < 600 ? e.code : 500, { error: e instanceof HttpError ? e.message : 'something went wrong' }, req.complete ? {} : { connection: 'close' })
}))
server.requestTimeout = 0 // large uploads over slow Wi-Fi
server.listen(PORT, () => log(`VatWatch on :${PORT}, printer ${IP}`))
connectLoop()

let closing = false
for (const sig of ['SIGTERM', 'SIGINT']) process.on(sig, async () => {
  if (closing) return
  closing = true
  await camera.stop()
  fs.rmSync(TMP, { recursive: true, force: true })
  process.exit(0)
})
