// VatWatch for Bambu Lab printers: the same status and camera endpoints as server.js, without a web page.
// It only watches. Current Bambu firmware refuses control commands from other apps unless Developer Mode is on.
// Works with models whose camera speaks RTSPS (X1, X2D, P2S, H2, H3). No npm dependencies, needs ffmpeg.
import http from 'node:http'
import net from 'node:net'
import tls from 'node:tls'
import path from 'node:path'
import crypto from 'node:crypto'
import { spawn } from 'node:child_process'

const env = process.env
const IP = (env.PRINTER_IP || '').trim()
const CODE = (env.ACCESS_CODE || '').trim()
const PORT = Number(env.PORT || 8488)
const FPS = Math.min(15, Math.max(1, Number(env.CAMERA_FPS) || 5))
const WIDTH = Math.min(1920, Math.max(160, Number(env.CAMERA_WIDTH) || 960))
const CAMERA_MODE = ['prints', 'always', 'on-demand'].includes(env.CAMERA_MODE) ? env.CAMERA_MODE : 'prints'

if (!/^\d{1,3}(\.\d{1,3}){3}$/.test(IP) || !CODE) {
  console.error('Set the Bambu printer\'s IPv4 address and access code (BAMBU_IP and BAMBU_ACCESS_CODE in .env).')
  process.exit(1)
}
const sleep = ms => new Promise(r => setTimeout(r, ms))
const hide = s => String(s).replaceAll(CODE, '***').replaceAll(encodeURIComponent(CODE), '***')
const log = (...a) => console.log(new Date().toISOString(), ...a.map(hide))
class HttpError extends Error { constructor(code, msg) { super(msg); this.code = code } }

// The printer's certificate is signed by Bambu's own authority, which differs by model, so it is not checked.
// TLS 1.2 is the limit because some Bambu firmware never answers a TLS 1.3 greeting.
const TLS = { host: IP, rejectUnauthorized: false, maxVersion: 'TLSv1.2' }

// ---------------------------------------------------------------- printer link: a minimal MQTT 3.1.1 client
let online = false, problem = null, report = {}, modules = [], serial = (env.PRINTER_SERIAL || '').trim()
let closing = false

const text = s => { const b = Buffer.from(s), n = Buffer.alloc(2); n.writeUInt16BE(b.length); return Buffer.concat([n, b]) }
function packet(type, ...parts) {
  const body = Buffer.concat(parts), size = []
  let n = body.length
  do { let b = n % 128; n = Math.floor(n / 128); if (n) b |= 128; size.push(b) } while (n)
  return Buffer.concat([Buffer.from([type, ...size]), body])
}
function* packets(state) { // takes whole packets off the front of state.buf
  for (;;) {
    const b = state.buf
    let size = 0, i = 1
    for (; ; i++) {
      if (i >= b.length) return
      if (i > 4) throw new Error('printer sent something that is not MQTT')
      size += (b[i] & 127) * 128 ** (i - 1)
      if (!(b[i] & 128)) break
    }
    if (b.length < i + 1 + size) return
    state.buf = b.subarray(i + 1 + size)
    yield { type: b[0] >> 4, qos: (b[0] >> 1) & 3, body: b.subarray(i + 1, i + 1 + size) }
  }
}

// Some models send only what changed, so every report is merged into the last one. Lists of numbered parts merge by id.
const isObject = v => v && typeof v === 'object' && !Array.isArray(v)
function merge(old, now) {
  if (isObject(old) && isObject(now)) {
    const out = { ...old }
    for (const [k, v] of Object.entries(now)) out[k] = merge(old[k], v)
    return out
  }
  if (Array.isArray(old) && Array.isArray(now) && now.length && now.every(x => isObject(x) && 'id' in x)) {
    const out = new Map(old.map(x => [x?.id, x]))
    for (const x of now) out.set(x.id, merge(out.get(x.id), x))
    return [...out.values()]
  }
  return now
}

function session() {
  return new Promise((resolve, reject) => {
    const sock = tls.connect({ ...TLS, port: 8883 }), state = { buf: Buffer.alloc(0) }, timers = []
    let lastSeen = Date.now(), lastReport = Date.now(), settled = false
    const finish = err => {
      if (settled) return
      settled = true
      timers.forEach(clearInterval); sock.destroy()
      err ? reject(err) : resolve()
    }
    const opening = setTimeout(() => finish(new Error('printer did not answer')), 10000)
    timers.push(opening)
    sock.on('error', finish)
    sock.on('close', () => finish(new Error('printer closed the connection')))
    const ask = o => sock.write(packet(0x30, text(`device/${serial}/request`), Buffer.from(JSON.stringify(o))))
    const askAll = () => ask({ pushing: { sequence_id: '0', command: 'pushall', version: 1, push_target: 1 } })
    sock.on('secureConnect', () => {
      if (!env.PRINTER_SERIAL) { // the certificate is issued to the serial number, which the topics need
        const cn = String(sock.getPeerCertificate().subject?.CN || '')
        if (!/^[A-Za-z0-9]{8,24}$/.test(cn)) return finish(new Error('could not read the serial number; set BAMBU_SERIAL in .env'))
        serial = cn
      }
      sock.write(packet(0x10, text('MQTT'), Buffer.from([4, 0xc2, 0, 60]), text(`vatwatch-${crypto.randomBytes(4).toString('hex')}`), text('bblp'), text(CODE)))
    })
    sock.on('data', d => {
      state.buf = Buffer.concat([state.buf, d]); lastSeen = Date.now()
      try {
        for (const p of packets(state)) {
          if (p.type === 2) {
            if (p.body[1]) return finish(new Error([4, 5].includes(p.body[1]) ? 'printer refused the access code' : `printer refused the connection (code ${p.body[1]})`))
            sock.write(packet(0x82, Buffer.from([0, 1]), text(`device/${serial}/report`), Buffer.from([0])))
          } else if (p.type === 9) {
            if (p.body[2] === 0x80) return finish(new Error('printer refused the status subscription'))
            clearTimeout(opening)
            online = true; problem = null
            log(`connected to ${env.PRINTER_NAME || 'the printer'}`)
            ask({ info: { sequence_id: '0', command: 'get_version' } }); askAll()
            timers.push(setInterval(() => {
              if (Date.now() - lastSeen > 50000) return finish(new Error('printer went quiet'))
              if (Date.now() - lastReport > 1500000) return finish(new Error('printer stopped sending its status'))
              sock.write(packet(0xc0))
            }, 20000))
            timers.push(setInterval(askAll, 600000)) // rarely, because full reports slow some models down
            push()
          } else if (p.type === 3) {
            const at = 2 + p.body.readUInt16BE(0) + (p.qos ? 2 : 0)
            let m
            try { m = JSON.parse(p.body.subarray(at)) } catch { continue }
            lastReport = Date.now()
            if (m.print?.command === 'push_status') { report = merge(report, m.print); camera.guard(); push() }
            if (m.info?.command === 'get_version' && Array.isArray(m.info.module)) { modules = m.info.module; push() }
          }
        }
      } catch (e) { finish(e) }
    })
  })
}

async function connectLoop() {
  let delay = 3000
  while (!closing) {
    try { await session() } catch (e) {
      if (online) delay = 3000
      if (problem !== e.message) log('printer link:', e.message)
      problem = e.message
    }
    online = false; camera.guard(); push()
    await sleep(delay)
    delay = Math.min(60000, delay * 1.6)
  }
}

// ---------------------------------------------------------------- flat status, with the same names server.js uses
const STATE = { IDLE: 'idle', INIT: 'idle', PREPARE: 'printing', SLICING: 'printing', RUNNING: 'printing', PAUSE: 'paused', FINISH: 'complete', FAILED: 'idle' }
const PHASE = {
  0: 'printing', 1: 'leveling the bed', 2: 'heating the bed', 3: 'compensating vibration', 4: 'changing filament', 6: 'paused, out of filament', 7: 'heating the nozzle',
  8: 'calibrating extrusion', 9: 'scanning the bed', 10: 'inspecting the first layer', 11: 'identifying the build plate', 13: 'homing', 14: 'cleaning the nozzle',
  16: 'paused', 17: 'paused, front cover came off', 19: 'calibrating flow', 22: 'unloading filament', 24: 'loading filament', 29: 'cooling the chamber', 35: 'paused, nozzle clogged', 39: 'calibrating the nozzle offset', 49: 'heating the chamber',
}
const num = v => (v != null && Number.isFinite(Number(v)) ? Math.round(Number(v) * 10) / 10 : null)
const packed = v => ({ c: v & 0xffff, targetC: (v >>> 16) & 0xffff }) // newer models put both temperatures in one number

function temperatures(r) {
  const d = r.device || {}, info = d.extruder?.info, active = (d.extruder?.state >> 4) & 15
  const bed = d.bed?.info?.temp != null ? packed(d.bed.info.temp) : { c: num(r.bed_temper), targetC: num(r.bed_target_temper) }
  const chamber = d.ctc?.info?.temp != null ? packed(d.ctc.info.temp) : { c: num(r.chamber_temper), targetC: null }
  let nozzles = (Array.isArray(info) ? info : []).filter(x => x?.temp != null)
    .map(x => ({ name: info.length > 1 ? { 0: 'right', 1: 'left' }[x.id] ?? String(x.id) : 'nozzle', active: info.length < 2 || x.id === active, ...packed(x.temp) }))
  if (!nozzles.length && r.nozzle_temper != null) nozzles = [{ name: 'nozzle', active: true, c: num(r.nozzle_temper), targetC: num(r.nozzle_target_temper) }]
  const n = nozzles.find(x => x.active) || nozzles[0]
  return { nozzleC: n?.c ?? null, nozzleTargetC: n?.targetC ?? null, nozzles, bedC: bed.c, bedTargetC: bed.targetC, chamberC: chamber.c, chamberTargetC: chamber.targetC }
}

function summary() {
  const r = report, known = !!r.gcode_state
  const state = online ? (known ? STATE[r.gcode_state] || 'unknown' : 'connecting') : 'offline'
  const printing = state === 'printing' || state === 'paused', active = printing || state === 'complete'
  const starting = ['PREPARE', 'SLICING'].includes(r.gcode_state) // until it runs, the numbers are still the last print's
  const remaining = printing && !starting ? Math.max(0, Math.round(Number(r.mc_remaining_time) * 60) || 0) : 0
  const start = Number(r.gcode_start_time) || 0
  const model = modules.map(m => m.product_name).find(Boolean) || null
  const code = Number(r.print_error) || 0
  let error = null
  if (!online) error = problem
  else if (code) error = `printer error ${(code >>> 0).toString(16).toUpperCase().padStart(8, '0').replace(/(.{4})/, '$1-')}`
  else if (r.gcode_state === 'FAILED') error = 'last print was stopped or failed'
  return {
    online, state, printing,
    phase: printing ? (starting ? 'preparing' : state === 'paused' && !/^paused/.test(PHASE[r.stg_cur]) ? 'paused' : PHASE[r.stg_cur] || 'printing') : null,
    printer: env.PRINTER_NAME || model || 'Bambu printer', model,
    firmware: modules.find(m => m.name === 'ota')?.sw_ver || null,
    file: active ? r.subtask_name || path.posix.basename(r.gcode_file || '') || null : null,
    layer: active && !starting ? r.layer_num || 0 : 0, layers: active && !starting ? r.total_layer_num || 0 : 0,
    percent: state === 'complete' ? 100 : printing && !starting ? Math.min(100, Math.max(0, num(r.mc_percent) || 0)) : 0,
    elapsedSeconds: printing && !starting && start > 1e9 ? Math.max(0, Math.round(Date.now() / 1000 - start)) : null, // null when the printer does not say
    remainingSeconds: remaining,
    finishesAt: remaining && state === 'printing' ? new Date(Date.now() + remaining * 1000).toISOString() : null,
    error,
    ...temperatures(r),
    timelapse: r.ipcam?.timelapse === 'enable',
    camera: camera.available(),
  }
}

const listeners = new Set()
let pushTimer = null
function push() { // at most once a second, since the printer reports about that often
  pushTimer ??= setTimeout(() => {
    pushTimer = null
    const line = `data: ${JSON.stringify(summary())}\n\n`
    for (const r of listeners) r.write(line)
  }, 1000)
}
setInterval(() => { for (const r of listeners) r.write(': keep-alive\n\n') }, 25000).unref()

// ---------------------------------------------------------------- camera: one upstream session shared by every viewer
const note = [] // recent camera events, shown at /api/camera/debug
function trace(raw) {
  const msg = hide(raw), last = msg.startsWith('ffmpeg: ') && note.slice(-6).find(e => e.msg === msg)
  if (last) { last.times++; last.at = new Date().toISOString(); return }
  note.push({ at: new Date().toISOString(), msg, times: 1 })
  if (note.length > 200) note.shift()
  log('camera:', msg)
}
const START_TIMEOUT = 20000, STALL_TIMEOUT = 15000
const LINGER = 60000 // opening the feed over and over makes it unreliable, so it stays open a while after the last viewer

// ffmpeg's own TLS trips over some Bambu firmware, so Node makes the connection and ffmpeg reads it through a local port.
async function relay(port) {
  const server = net.createServer(client => {
    server.close()
    const up = tls.connect({ ...TLS, port }), local = `rtsp://127.0.0.1:${server.localPort}`, real = `rtsps://${IP}:${port}`
    let buf = Buffer.alloc(0)
    client.on('data', d => { // requests are text, mixed with binary control frames that start with "$"
      buf = Buffer.concat([buf, d])
      while (buf.length) {
        if (buf[0] === 0x24) {
          if (buf.length < 4 || buf.length < 4 + buf.readUInt16BE(2)) return
          const n = 4 + buf.readUInt16BE(2)
          up.write(buf.subarray(0, n)); buf = buf.subarray(n); continue
        }
        const end = buf.indexOf('\r\n\r\n')
        if (end < 0) return
        const req = buf.subarray(0, end + 4).toString('latin1'), eol = req.indexOf('\r\n')
        // Only the first line: the login header is signed over the address as ffmpeg wrote it.
        up.write(req.slice(0, eol).replace(local, real) + req.slice(eol), 'latin1')
        buf = buf.subarray(end + 4)
      }
    })
    up.pipe(client)
    up.on('error', e => trace(`printer's camera connection failed: ${e.code || e.message}`))
    client.on('error', () => {})
    up.on('close', () => client.destroy())
    client.on('close', () => up.destroy())
  })
  await new Promise((res, rej) => server.once('error', rej).listen(0, '127.0.0.1', res))
  server.localPort = server.address().port
  return server
}

const camera = {
  proc: null, starting: null, stopping: null, viewers: new Set(), idle: null, watch: null,
  frame: null, frameAt: 0, savedAt: 0, frames: 0, startedAt: 0, lastExit: null,

  address() { return String(report.ipcam?.rtsp_url || '') },
  blocked() {
    if (!online) return 'printer is offline'
    if (!report.gcode_state) return 'waiting for the printer\'s first status'
    if (this.address() === 'disable') return 'turn on "LAN Only Liveview" in the printer\'s settings'
    return null
  },
  available() { const why = this.blocked(); return { ready: !why, reason: why, live: !!this.proc, mode: CAMERA_MODE, ...this.picture() } },
  picture() { return this.frame ? { pictureAt: new Date(this.savedAt).toISOString(), pictureAgeSeconds: Math.round((Date.now() - this.savedAt) / 1000) } : { pictureAt: null, pictureAgeSeconds: null } },
  guard() { const why = this.blocked(); if (this.proc && why) this.stop(why) },

  async start() {
    if (this.stopping) await this.stopping
    if (this.proc) return
    return this.starting ??= this.open().finally(() => { this.starting = null; if (!this.viewers.size) this.remove(null) })
  },
  async open() {
    // Only the port and path come from the printer. The address is always the one in the settings.
    let port = 322, where = '/streaming/live/1'
    try { const u = new URL(this.address()); port = Number(u.port) || 322; if (u.pathname.length > 1) where = u.pathname } catch {}
    const link = await relay(port)
    const url = `rtsp://bblp:${encodeURIComponent(CODE)}@127.0.0.1:${link.localPort}${where}`
    // Arrival times are used because the printer's own timestamps can jump by hours, which stalls the picture.
    const proc = spawn('ffmpeg', ['-hide_banner', '-loglevel', 'repeat+warning', '-nostats', '-nostdin', '-use_wallclock_as_timestamps', '1', '-rtsp_transport', 'tcp', '-allowed_media_types', 'video', '-timeout', '10000000', '-i', url,
      '-an', '-vf', `fps=${FPS},scale=${WIDTH}:-2`, '-c:v', 'mjpeg', '-q:v', '6', '-f', 'image2pipe', 'pipe:1'], { stdio: ['ignore', 'pipe', 'pipe'] })
    this.proc = proc; this.startedAt = Date.now(); this.frames = 0; this.frameAt = 0
    trace('opening the camera')
    let buf = Buffer.alloc(0), errs = ''
    proc.stdout.on('data', d => {
      buf = Buffer.concat([buf, d])
      for (let end; (end = buf.indexOf(Buffer.from([0xff, 0xd9]))) !== -1;) { this.emit(buf.subarray(0, end + 2)); buf = buf.subarray(end + 2) }
      if (buf.length > 8e6) buf = Buffer.alloc(0)
    })
    proc.stderr.on('data', d => {
      const lines = (errs + d).split(/[\r\n]+/)
      errs = lines.pop().slice(-2000)
      for (const l of lines) if (l.trim()) trace('ffmpeg: ' + l.trim().replace(/ @ 0x[0-9a-f]+/g, '').slice(0, 300))
    })
    proc.on('error', e => trace('ffmpeg: ' + e.message))
    this.watch = setInterval(() => {
      const quiet = Date.now() - (this.frameAt || this.startedAt)
      if (quiet > (this.frames ? STALL_TIMEOUT : START_TIMEOUT)) this.stop(this.frames ? `no picture for ${Math.round(quiet / 1000)} s` : 'the first picture never arrived')
    }, 2000)
    proc.on('close', (code, signal) => {
      clearInterval(this.watch); link.close()
      this.lastExit = { at: new Date().toISOString(), code, signal, frames: this.frames, ranSeconds: Math.round((Date.now() - this.startedAt) / 1000) }
      trace(`camera closed after ${this.lastExit.ranSeconds} s and ${this.frames} pictures`)
      if (this.proc === proc) this.proc = null
      for (const v of [...this.viewers]) v.end()
      push()
    })
    push()
  },
  emit(jpg) {
    if (!this.frames++) trace(`first picture after ${((Date.now() - this.startedAt) / 1000).toFixed(1)} s`)
    this.frame = Buffer.from(jpg); this.frameAt = this.savedAt = Date.now()
    for (const v of this.viewers) v.frame(this.frame)
  },
  stop(why) {
    const proc = this.proc
    if (!proc) return this.stopping || Promise.resolve()
    return this.stopping ??= new Promise(res => {
      trace(`closing the camera: ${why}`)
      const late = setTimeout(() => proc.kill('SIGKILL'), 4000)
      proc.once('close', () => { clearTimeout(late); res() })
      proc.kill('SIGTERM') // lets ffmpeg end the session properly, since the printer accepts very few
    }).finally(() => { this.stopping = null })
  },
  async add(viewer) {
    const why = this.blocked()
    if (why) throw new HttpError(409, why)
    clearTimeout(this.idle)
    this.viewers.add(viewer)
    try { await this.start() } catch (e) { trace(`could not open the camera: ${e.message}`); this.remove(viewer); throw e }
  },
  remove(viewer) {
    this.viewers.delete(viewer)
    clearTimeout(this.idle)
    if (!this.viewers.size) this.idle = setTimeout(() => { if (!this.viewers.size) this.stop('nobody is watching') }, LINGER)
  },
  debug() { return { now: new Date().toISOString(), ...this.available(), viewers: this.viewers.size, pictures: this.frames, lastExit: this.lastExit, events: note } },
}

// Holds one steady session open so the saved picture stays fresh, instead of opening the camera again for every request.
const keeper = {
  viewer: null, retryAt: 0, failures: 0, lastPrinting: 0,
  wanted() {
    if (CAMERA_MODE === 'on-demand' || camera.blocked()) return false
    if (CAMERA_MODE === 'always') return true
    if (summary().printing) this.lastPrinting = Date.now()
    return Date.now() - this.lastPrinting < 60000 // stay a minute longer to catch the finished print
  },
  async tick() {
    if (!this.wanted()) { if (this.viewer) { const v = this.viewer; this.viewer = null; camera.remove(v) } return }
    if (this.viewer) { if (camera.frames > 20) this.failures = 0; return }
    if (Date.now() < this.retryAt) return
    const v = this.viewer = { frame() {}, end: () => { if (this.viewer === v) this.failed(v) } }
    try { await camera.add(v) } catch { if (this.viewer === v) this.failed(v) }
  },
  failed(v) {
    this.viewer = null
    camera.remove(v)
    this.retryAt = Date.now() + Math.min(300000, 15000 * 2 ** this.failures++) // back off, so a refusing printer is not hammered
  },
}
setInterval(() => { if (!closing) keeper.tick() }, 3000).unref()

// ---------------------------------------------------------------- web server, read-only
const json = (res, code, body, extra = {}) => { res.writeHead(code, { 'content-type': 'application/json', 'cache-control': 'no-store', ...extra }); res.end(JSON.stringify(body)) }

async function route(req, res) {
  const p = new URL(req.url, 'http://x').pathname
  if (req.method !== 'GET') throw new HttpError(405, 'this service only watches the printer')
  if (p === '/api/status') return json(res, 200, summary(), { 'access-control-allow-origin': '*' })
  if (p === '/api/events') {
    res.writeHead(200, { 'content-type': 'text/event-stream', 'cache-control': 'no-store', 'x-accel-buffering': 'no' })
    res.write(`data: ${JSON.stringify(summary())}\n\n`)
    listeners.add(res); return res.on('close', () => listeners.delete(res))
  }
  if (p === '/api/camera/debug') return json(res, 200, camera.debug())
  if (p === '/api/camera/snapshot.jpg') { // always the saved picture: widgets can ask as often as they like without touching the printer
    if (!camera.frame) throw new HttpError(404, 'no picture yet')
    const pic = camera.picture()
    res.writeHead(200, { 'content-type': 'image/jpeg', 'cache-control': 'no-store', 'access-control-allow-origin': '*', 'access-control-expose-headers': 'x-picture-age', 'last-modified': new Date(pic.pictureAt).toUTCString(), 'x-picture-age': pic.pictureAgeSeconds })
    return res.end(camera.frame)
  }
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
  if (p === '/healthz') return json(res, 200, { ok: true, printerOnline: online })
  throw new HttpError(404, 'not found')
}

http.createServer((req, res) => route(req, res).catch(e => {
  if (!(e instanceof HttpError)) log('error:', req.method, req.url.split('?')[0], e.message)
  if (res.headersSent) return res.destroy()
  json(res, e instanceof HttpError ? e.code : 500, { error: e instanceof HttpError ? e.message : 'something went wrong' })
})).listen(PORT, () => log(`VatWatch for Bambu on :${PORT}, printer ${IP}`))
connectLoop()

for (const sig of ['SIGTERM', 'SIGINT']) process.on(sig, async () => {
  if (closing) return
  closing = true
  await camera.stop('app is shutting down')
  process.exit(0)
})
