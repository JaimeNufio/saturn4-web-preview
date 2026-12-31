// VatWatch: a small bridge between an SDCP v3 resin printer and a web page / widgets.
// No npm dependencies. Needs Node 22+ (built-in WebSocket) and ffmpeg for the camera.
import http from 'node:http'
import dgram from 'node:dgram'
import net from 'node:net'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import crypto from 'node:crypto'
import { spawn } from 'node:child_process'
import { pipeline } from 'node:stream/promises'
import { Readable, Transform } from 'node:stream'
import { fileURLToPath } from 'node:url'
import { Library, readGoo, HEADER_BYTES } from './library.js'

const env = process.env
const IP = (env.PRINTER_IP || '').trim()
const PORT = Number(env.PORT || 8485)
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
let library
try { library = new Library(env.DATA_DIR || '/data', log) } catch (e) {
  log(`cannot write to ${env.DATA_DIR || '/data'} (${e.code}), so file details will be lost on restart`)
  library = new Library(path.join(TMP, 'data'), log)
}
class HttpError extends Error { constructor(code, msg) { super(msg); this.code = code } }

// ---------------------------------------------------------------- printer link
const MACHINE = { 0: 'idle', 1: 'printing', 2: 'receiving file', 3: 'exposure test', 4: 'self-test' }
const PHASE = { 0: 'idle', 1: 'homing', 2: 'lowering', 3: 'exposing', 4: 'lifting', 5: 'pausing', 6: 'paused', 7: 'stopping', 8: 'stopped', 9: 'complete', 10: 'checking file' }
const START_ACK = { 1: 'printer is busy', 2: 'file not found', 3: 'file failed its checksum', 4: 'file could not be read', 5: 'wrong resolution for this printer', 6: 'unknown file format', 7: 'sliced for a different printer' }
const PRINT_ERR = { 1: 'file failed its checksum', 2: 'file could not be read', 3: 'wrong resolution', 4: 'wrong file format', 5: 'sliced for a different printer' }

let ws = null, ident = null, online = false, lastSeen = 0, rawStatus = {}, attrs = {}
let upload = null // { name, phase, percent, error }
const waiting = new Map()
let closing = false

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
      quiet(command(1)); quiet(command(0)); quiet(scan())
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
    camera.count()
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
    resinMl: active ? library.get(`/local/${path.posix.basename(p.Filename || '')}`)?.ml ?? null : null,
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
const note = [] // recent camera events, shown on the page and at /api/camera/debug
function trace(msg) {
  const last = msg.startsWith('ffmpeg: ') && note.slice(-6).find(e => e.msg === msg) // fold ffmpeg's repeats instead of flooding the log
  if (last) { last.times++; last.at = new Date().toISOString(); return }
  note.push({ at: new Date().toISOString(), msg, times: 1 })
  if (note.length > 200) note.shift()
  log('camera:', msg)
}
const CAMERA_MODE = ['prints', 'always', 'on-demand'].includes(env.CAMERA_MODE) ? env.CAMERA_MODE : 'prints'
const START_TIMEOUT = 20000, STALL_TIMEOUT = 15000

// Sits between ffmpeg and the printer's camera for two reasons:
// - The printer only sends video over UDP, which is awkward to receive in a container. The relay takes it on one fixed
//   pair of ports and hands it to ffmpeg over a local TCP connection.
// - ffmpeg often exits without sending TEARDOWN, which leaves a camera slot taken on the printer. The relay owns the
//   session, so however ffmpeg ends, TEARDOWN is sent and its reply awaited.
const UDP_PORT = Number(env.CAMERA_UDP_PORT) || 8486

function bindUdp(port) {
  return new Promise((res, rej) => {
    const sock = dgram.createSocket('udp4')
    sock.once('error', e => { try { sock.close() } catch {} rej(new HttpError(503, `camera port ${port}/udp is not available (${e.code})`)) })
    sock.bind(port, () => { try { sock.setRecvBufferSize(4 << 20) } catch {} res(sock) })
  })
}

async function relay(target) {
  const to = new URL(target), base = target.replace(/\/+$/, '')
  const rtp = await bindUdp(UDP_PORT)
  const rtcp = await bindUdp(UDP_PORT + 1).catch(e => { rtp.close(); throw e })
  let up = null, client = null, session = null, serverPorts = null, goodbye = null, answered = null
  let packets = 0, strangers = 0
  const setups = new Set()

  ;[rtp, rtcp].forEach((sock, channel) => {
    sock.on('error', () => {})
    sock.on('message', (d, from) => {
      if (from.address !== to.hostname) { if (!strangers++) trace(`ignored video data from ${from.address}, which is not the printer`); return }
      if (channel === 0 && !packets++) trace('video data is arriving')
      if (!client || client.destroyed || goodbye || client.writableLength > 4e6) return
      const head = Buffer.from([0x24, channel, d.length >> 8, d.length & 255])
      client.write(Buffer.concat([head, d]))
    })
  })
  // Sending first opens the way back through NAT, in case the UDP ports are not published.
  const punch = () => serverPorts?.forEach((port, i) => port && (i ? rtcp : rtp).send(Buffer.from(i ? [0x80, 0xc9, 0, 1, 0, 0, 0, 0] : [0x80, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]), port, to.hostname, () => {}))

  function fromPrinter(head, body) {
    const status = head.slice(0, head.indexOf('\r\n')), cseq = head.match(/^CSeq: *(\d+)/im)?.[1]
    if (cseq === '99999') return answered?.('printer confirmed it')
    if (!/^RTSP\/1\.0 200/.test(status)) trace(`printer answered "${status.slice(0, 80)}"`)
    session ??= head.match(/^Session: *([^;\r\n]+)/im)?.[1].trim() || null
    if (setups.delete(cseq) && /^RTSP\/1\.0 200/.test(status)) {
      const t = head.match(/^Transport: *([^\r\n]+)/im)?.[1] || ''
      trace(`printer's video transport: ${t.slice(0, 160) || 'not given'}`)
      const echoed = t.match(/client_port=(\d+)/i)?.[1]
      if (echoed && Number(echoed) !== UDP_PORT) trace(`printer misread our port: it will send to ${echoed}, not ${UDP_PORT}`)
      const p = t.match(/server_port=(\d+)(?:-(\d+))?/i)
      if (p) serverPorts = [Number(p[1]), Number(p[2] || Number(p[1]) + 1)]
      head = head.replace(/^Transport:[^\r\n]*/im, 'Transport: RTP/AVP/TCP;unicast;interleaved=0-1')
      punch()
    }
    if (!goodbye) client.write(Buffer.concat([Buffer.from(head, 'latin1'), body]))
  }

  const server = net.createServer(c => {
    server.close()
    client = c
    up = net.connect({ host: to.hostname, port: Number(to.port) || 554 })
    let buf = Buffer.alloc(0), back = Buffer.alloc(0)
    client.on('data', d => { // requests are text, mixed with binary control frames that start with "$"
      buf = Buffer.concat([buf, d])
      while (buf.length) {
        if (buf[0] === 0x24) {
          if (buf.length < 4 || buf.length < 4 + buf.readUInt16BE(2)) return
          const n = 4 + buf.readUInt16BE(2)
          if (serverPorts && buf[1] === 1 && !goodbye) rtcp.send(Buffer.from(buf.subarray(4, n)), serverPorts[1], to.hostname, () => {})
          buf = buf.subarray(n); continue
        }
        const end = buf.indexOf('\r\n\r\n')
        if (end < 0) return
        let req = buf.subarray(0, end + 4).toString('latin1').replace(/^(\w+) rtsp:\/\/127\.0\.0\.1:\d+/, `$1 rtsp://${to.host}`)
        buf = buf.subarray(end + 4)
        if (/^SETUP /.test(req)) {
          setups.add(req.match(/^CSeq: *(\d+)/im)?.[1])
          // Written exactly like this on purpose: the printer reads nothing but this form and otherwise sends video to a junk port.
          req = req.replace(/^Transport:[^\r\n]*/im, `Transport: RTP/AVP/UDP;unicast;client_port=${UDP_PORT}-${UDP_PORT + 1}`)
        }
        if (/^TEARDOWN /.test(req)) bye(); else if (!goodbye) up.write(req, 'latin1')
      }
    })
    up.on('data', d => {
      back = Buffer.concat([back, d])
      for (;;) {
        const end = back.indexOf('\r\n\r\n')
        if (end < 0) return
        const head = back.subarray(0, end + 4).toString('latin1'), len = Number(head.match(/^Content-Length: *(\d+)/im)?.[1] || 0)
        if (back.length < end + 4 + len) return
        const body = Buffer.from(back.subarray(end + 4, end + 4 + len))
        back = back.subarray(end + 4 + len)
        fromPrinter(head, body)
      }
    })
    for (const x of [client, up]) x.on('error', e => { if (x === up && !goodbye) trace(`printer's camera connection failed: ${e.code}`) })
    client.on('close', bye)
    up.on('close', () => { client.destroy(); answered?.('printer closed the connection'); if (!goodbye) trace('printer closed the camera connection'); bye() })
  })
  function bye() {
    return goodbye ??= (async () => {
      if (up && !up.destroyed && session) {
        const reply = new Promise(res => { answered = res; setTimeout(res, 3000, 'no answer from the printer') })
        up.write(`TEARDOWN ${base} RTSP/1.0\r\nCSeq: 99999\r\nSession: ${session}\r\nUser-Agent: VatWatch\r\n\r\n`)
        trace(`ended the camera session: ${await reply}`)
      }
      if (serverPorts) trace(packets ? `received ${packets} video packets` : `no video data arrived; check that ${UDP_PORT}-${UDP_PORT + 1}/udp are published in compose.yaml`)
      up?.end(); up?.destroySoon()
      server.close()
      await Promise.all([rtp, rtcp].map(x => new Promise(res => x.close(res))))
    })()
  }
  await new Promise((res, rej) => server.once('error', rej).listen(0, '127.0.0.1', res))
  return { url: `rtsp://127.0.0.1:${server.address().port}${to.pathname}${to.search}`, bye }
}

const camera = {
  proc: null, link: null, starting: null, stopping: null, viewers: new Set(), idle: null, watch: null,
  frame: null, frameAt: 0, savedAt: 0, frames: 0, startedAt: 0, lastExit: null, lastRefusal: null, slots: null,

  blocked() {
    if (!online) return 'printer is offline'
    if (env.CAMERA === 'off') return 'camera is turned off in the settings'
    if (attrs.CameraStatus === 0) return 'printer reports no camera'
    const p = rawStatus.PrintInfo || {}
    if ([].concat(rawStatus.CurrentStatus ?? 0).includes(1) && (p.CurrentLayer || 0) < CAMERA_FROM_LAYER) return `camera opens at layer ${CAMERA_FROM_LAYER}`
    return null
  },
  // The printer's session count is shown but never used to refuse: it lags, and only the printer knows if a slot is free.
  available() { const why = this.blocked(); return { ready: !why, reason: why, live: !!this.proc, used: attrs.NumberOfVideoStreamConnected ?? null, max: attrs.MaximumVideoStreamAllowed ?? null, mode: CAMERA_MODE, ...this.picture() } },
  picture() { return this.frame ? { pictureAt: new Date(this.savedAt).toISOString(), pictureAgeSeconds: Math.round((Date.now() - this.savedAt) / 1000) } : { pictureAt: null, pictureAgeSeconds: null } },
  guard() { const why = this.blocked(); if (this.proc && why) this.stop(why) },
  count() {
    const now = `${attrs.NumberOfVideoStreamConnected ?? '?'} of ${attrs.MaximumVideoStreamAllowed ?? '?'}`
    if (now !== this.slots) { trace(`printer reports ${now} camera sessions in use`); this.slots = now }
  },
  // The count only arrives when asked for, so ask a few times around every open and close.
  recount() { for (const ms of [500, 3000, 8000, 15000]) setTimeout(() => command(1).catch(() => {}), ms).unref() },

  async start() {
    if (this.stopping) await this.stopping
    if (this.proc) return
    return this.starting ??= this.open().finally(() => { this.starting = null; if (!this.viewers.size) this.remove(null) })
  },
  async open() {
    let url = env.CAMERA_URL
    if (!url) {
      const r = await command(386, { Enable: 1 })
      trace(`asked the printer to open the camera: code ${r.Ack ?? '?'}, address ${r.VideoUrl || 'none'}`)
      if (r.Ack) {
        this.recount()
        this.lastRefusal = r.Ack === 1 ? 'printer says all camera slots are in use; close the camera in the ELEGOO app or slicer, then try again' : r.Ack === 2 ? 'printer reports no camera' : `camera refused to start (code ${r.Ack})`
        throw new HttpError(503, this.lastRefusal)
      }
      this.lastRefusal = null
      url = r.VideoUrl || `rtsp://${IP}:554/video`
      if (!/^rtsp:\/\//i.test(url)) url = 'rtsp://' + url
      if (new URL(url).hostname !== IP) { this.release(); throw new HttpError(502, 'printer returned an unexpected camera address') }
    }
    let link = null
    if (/^rtsp:/i.test(url)) try { link = await relay(url) } catch (e) { this.release(); throw e }
    if (link) url = link.url
    this.link = link
    const input = /^rtsp:/i.test(url) ? ['-rtsp_transport', 'tcp', '-allowed_media_types', 'video', '-reorder_queue_size', '200', '-max_delay', '500000', '-timeout', '10000000', '-i', url] : ['-re', '-stream_loop', '-1', '-i', url]
    const level = ['error', 'warning', 'info', 'verbose', 'debug'].includes(env.CAMERA_LOG) ? env.CAMERA_LOG : 'warning'
    const proc = spawn('ffmpeg', ['-hide_banner', '-loglevel', `repeat+${level}`, '-nostats', '-nostdin', ...input, '-an', '-vf', `fps=${FPS},scale=${WIDTH}:-2`, '-c:v', 'mjpeg', '-q:v', '6', '-f', 'image2pipe', 'pipe:1'], { stdio: ['ignore', 'pipe', 'pipe'] })
    this.proc = proc; this.startedAt = Date.now(); this.frames = 0; this.frameAt = 0
    trace(`ffmpeg started (pid ${proc.pid})`)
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
      clearInterval(this.watch)
      if (errs.trim()) trace('ffmpeg: ' + errs.trim().slice(0, 300))
      this.lastExit = { at: new Date().toISOString(), code, signal, frames: this.frames, ranSeconds: Math.round((Date.now() - this.startedAt) / 1000) }
      trace(`ffmpeg ended (code ${code}, signal ${signal || 'none'}) after ${this.lastExit.ranSeconds} s and ${this.frames} pictures`)
      if (this.proc === proc) this.proc = null
      if (this.frames) saveStill()
      for (const v of [...this.viewers]) v.end()
      push()
      // It quit by itself, so the printer still has to be told. A new viewer waits for this too.
      if (!this.stopping) this.stopping = (async () => { await link?.bye(); await this.release() })().finally(() => { this.stopping = null })
    })
    this.recount(); push()
  },
  emit(jpg) {
    if (!this.frames++) trace(`first picture after ${((Date.now() - this.startedAt) / 1000).toFixed(1)} s`)
    this.frame = Buffer.from(jpg); this.frameAt = this.savedAt = Date.now()
    for (const v of this.viewers) v.frame(this.frame)
  },
  async release() {
    if (env.CAMERA_URL) return
    const r = await command(386, { Enable: 0 }).catch(e => ({ Ack: e.message }))
    trace(`told the printer the camera is closed: code ${r.Ack ?? '?'}`)
    this.recount()
  },
  stop(why = 'requested') {
    const proc = this.proc
    if (!proc) return this.stopping || Promise.resolve()
    const link = this.link
    return this.stopping ??= (async () => {
      trace(`closing the camera: ${why}`)
      await link?.bye()
      await new Promise(res => {
        const late = setTimeout(() => proc.kill('SIGKILL'), 4000)
        proc.once('close', () => { clearTimeout(late); res() })
        if (proc.exitCode !== null || proc.signalCode) { clearTimeout(late); return res() }
        proc.kill('SIGTERM')
      })
      await this.release()
    })().finally(() => { this.stopping = null })
  },
  async add(viewer) {
    const why = this.blocked()
    if (why) throw new HttpError(409, why)
    clearTimeout(this.idle)
    this.viewers.add(viewer)
    trace(`${viewer.label || 'viewer'} joined, ${this.viewers.size} watching`)
    try { await this.start() } catch (e) { trace(`could not open the camera: ${e.message}`); this.remove(viewer); throw e }
  },
  remove(viewer) {
    if (this.viewers.delete(viewer)) trace(`${viewer.label || 'viewer'} left, ${this.viewers.size} watching`)
    clearTimeout(this.idle)
    if (!this.viewers.size) this.idle = setTimeout(() => { if (!this.viewers.size) this.stop('nobody is watching') }, 8000)
  },
  async reset() { trace('reset requested'); if (this.proc) await this.stop('reset'); else await this.release(); this.lastRefusal = null; push() },
  debug() {
    return {
      now: new Date().toISOString(), firmware: attrs.FirmwareVersion || null, ...this.available(), viewers: this.viewers.size,
      ffmpeg: this.proc ? { pid: this.proc.pid, upSeconds: Math.round((Date.now() - this.startedAt) / 1000), pictures: this.frames, secondsSincePicture: this.frameAt ? Math.round((Date.now() - this.frameAt) / 1000) : null } : null,
      lastExit: this.lastExit, lastRefusal: this.lastRefusal, cameraStatus: attrs.CameraStatus ?? null, events: note,
    }
  },
}

// The last picture is written down when the camera closes, so it is still there after a restart. The file's date is the picture's.
const STILL = path.join(library.dir, 'last-picture.jpg')
function saveStill() {
  if (!camera.frame) return
  try {
    fs.writeFileSync(STILL + '.new', camera.frame)
    fs.utimesSync(STILL + '.new', camera.savedAt / 1000, camera.savedAt / 1000)
    fs.renameSync(STILL + '.new', STILL)
  } catch (e) { log('the last picture could not be saved:', e.message) }
}
try { camera.savedAt = fs.statSync(STILL).mtimeMs; camera.frame = fs.readFileSync(STILL) } catch {} // none yet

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
    const want = this.wanted()
    if (!want) { if (this.viewer) { const v = this.viewer; this.viewer = null; camera.remove(v) } return }
    if (this.viewer) { if (camera.frames > 20) this.failures = 0; return }
    if (Date.now() < this.retryAt) return
    const v = this.viewer = { label: 'picture saver', frame() {}, end: () => { if (this.viewer === v) this.failed(v) } }
    try { await camera.add(v) } catch { if (this.viewer === v) this.failed(v) }
  },
  failed(v) {
    this.viewer = null
    camera.remove(v)
    this.retryAt = Date.now() + Math.min(300000, 15000 * 2 ** this.failures++) // back off, so a refusing printer is not hammered
  },
}
setInterval(() => { if (!closing) keeper.tick() }, 3000).unref()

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

// Keeps the library in step with the printer, so files sent by a slicer get a date too.
let known = { at: 0, list: [] }
async function scan(maxAge = 0) {
  if (Date.now() - known.at <= maxAge) return known.list
  const list = await listFiles()
  library.sync(list.map(f => f.path))
  known = { at: Date.now(), list }
  return list
}
setInterval(() => { if (online && !upload?.phase.match(/ing$/)) scan().catch(() => {}) }, 600000).unref()

const SORTS = { name: f => f.name.toLowerCase(), size: f => f.size, date: f => f.added, ml: f => f.ml, time: f => f.seconds }
const page = (u, items) => {
  const from = Math.max(0, parseInt(u.searchParams.get('offset')) || 0), n = Math.min(100, Math.max(1, parseInt(u.searchParams.get('limit')) || 20))
  return { total: items.length, items: items.slice(from, from + n) }
}
async function fileList(u) {
  const list = await scan(u.searchParams.get('offset') > 0 ? 60000 : 3000)
  await Promise.race([allPrints().catch(() => {}), sleep(6000)]) // details from past prints, if they come quickly
  const past = {}
  for (const h of Object.values(library.prints)) {
    const p = past[h.name] ??= {}
    if (h.hasThumbnail && !(p.shot?.started > h.started)) p.shot = h
    if (h.result === 'completed' && !(p.done?.started > h.started)) p.done = h
  }
  const key = SORTS[u.searchParams.get('sort')] || SORTS.date, dir = u.searchParams.get('dir') === 'asc' ? 1 : -1
  const names = new Intl.Collator('en', { numeric: true }).compare
  const items = list.map(f => {
    const i = library.get(f.path) || {}, p = past[f.name] || {}
    return {
      ...f, size: i.size ?? null, added: i.added ?? null, layers: i.layers ?? (p.done?.layers || null),
      ml: i.ml ?? (p.done?.resinMl || null), seconds: i.seconds ?? (p.done?.ended > p.done?.started ? p.done.ended - p.done.started : null),
      thumbnail: i.preview ? `/api/files/thumbnail?path=${encodeURIComponent(f.path)}&v=${i.added}` : p.shot ? `/api/history/${p.shot.id}/thumbnail` : null,
    }
  }).sort((a, b) => {
    const x = key(a), y = key(b)
    if (x == null || y == null) return x == null && y == null ? names(a.name, b.name) : x == null ? 1 : -1 // unknown always goes last
    return (typeof x === 'string' ? names(x, y) : x - y) * dir || names(a.name, b.name)
  })
  return page(u, items)
}

async function startPrint(file) {
  if (!isPath(file) || !isPlate(file)) throw new HttpError(400, 'pick a .goo or .ctb file from the list')
  if (upload && !['done', 'failed'].includes(upload.phase)) throw new HttpError(409, 'wait for the upload to finish')
  if (!['idle', 'complete'].includes(summary().state)) throw new HttpError(409, `printer is ${summary().state}`)
  await camera.stop('a print is starting')
  for (let i = 0; ; i++) { // a file that has only just landed is refused as "busy" for a few seconds
    const r = await command(128, { Filename: file, StartLayer: 0 }, 15000)
    if (!r.Ack) return
    if (r.Ack !== 1 || i >= 5) throw new HttpError(409, START_ACK[r.Ack] || `printer refused (code ${r.Ack})`)
    await sleep(4000)
  }
}

// Also called on its own before the browser starts sending, so a refusal arrives as a readable message.
function checkUpload(rawName, size) {
  const name = cleanName(rawName)
  if (!isPlate(name)) throw new HttpError(400, 'only .goo and .ctb files can be sent')
  if (!online) throw new HttpError(503, 'printer is offline')
  if (summary().printing) throw new HttpError(409, 'not while a print is running')
  if (upload && !['done', 'failed'].includes(upload.phase)) throw new HttpError(409, 'another upload is running')
  if (size > MAX_BYTES) throw new HttpError(413, 'file is too large')
  return name
}

async function receive(req, rawName) {
  const name = checkUpload(rawName, Number(req.headers['content-length'] || 0))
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
  let details = null
  try {
    const fh = await fs.promises.open(tmp, 'r'), head = Buffer.alloc(HEADER_BYTES)
    try { const { bytesRead } = await fh.read(head, 0, HEADER_BYTES, 0); details = readGoo(head.subarray(0, bytesRead)) } finally { await fh.close() }
  } catch (e) { log('could not read file details:', e.message) }
  forward(name, tmp, size, md5.digest('hex')).then(() => {
    const { preview = null, ...rest } = details || {}
    library.add(`/local/${name}`, { added: Date.now(), size, ...rest }, preview)
    known.at = 0; upload = { ...upload, phase: 'done' }
  }).catch(e => {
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
    if ((await listFiles().catch(() => [])).some(f => f.place === 'local' && f.name === name)) return
  }
  throw new Error('sent, but the printer never listed the file')
}

// The printer keeps a long history. Finished prints never change, so each is fetched once and remembered.
let printIds = { at: 0, ids: [] }
async function fetchPrints(ids) {
  for (let i = 0; i < ids.length; i += 10) {
    const r = await command(321, { Id: ids.slice(i, i + 10) }, 12000)
    for (const h of r.HistoryDetailList || []) library.prints[h.TaskId] = {
      id: h.TaskId, name: path.posix.basename(h.TaskName || ''), started: h.BeginTime || null, ended: h.EndTime || null,
      result: { 1: 'completed', 2: 'error', 3: 'stopped' }[h.TaskStatus] || 'unknown',
      layers: h.AlreadyPrintLayer ?? null, resinMl: h.CurrentLayerTalVolume ?? null,
      hasThumbnail: !!h.Thumbnail, hasTimelapse: h.TimeLapseVideoStatus === 1 && !!h.TimeLapseVideoUrl,
      settled: [1, 2, 3].includes(h.TaskStatus) && ![3].includes(h.TimeLapseVideoStatus),
    }
  }
  if (ids.length) library.save()
}
async function listPrints(maxAge = 5000) {
  if (Date.now() - printIds.at > maxAge) {
    const ids = [...new Set((await command(320)).HistoryData || [])].slice(0, 500)
    for (const id of Object.keys(library.prints)) if (!ids.includes(id)) delete library.prints[id]
    printIds = { at: Date.now(), ids }
  }
  return printIds.ids
}
let gathering = null
function allPrints() {
  return gathering ??= (async () => { await fetchPrints((await listPrints(60000)).filter(id => !library.prints[id]?.settled)) })().finally(() => { gathering = null })
}
async function history(u) {
  const { total, items } = page(u, await listPrints(u.searchParams.get('offset') > 0 ? 60000 : 3000))
  const first = !(u.searchParams.get('offset') > 0)
  await fetchPrints(items.filter(id => first || !library.prints[id]?.settled)) // the newest may still gain a timelapse
  return { total, items: items.map(id => library.prints[id]).filter(Boolean).map(({ settled, ...h }) => {
    const f = library.get(`/local/${h.name}`)
    return { ...h, resinMl: h.resinMl || (h.result === 'completed' && f?.ml) || null }
  }) }
}

// The printer's previews are about half a megabyte each, so a small copy is made once and kept.
let shrinking = Promise.resolve()
function printThumb(id) {
  const file = library.thumb('print:' + id)
  if (fs.existsSync(file)) return file
  const job = shrinking.then(async () => {
    if (fs.existsSync(file)) return
    const r = await printerMedia(id, 'thumbnail')
    const pic = Buffer.from(await r.arrayBuffer())
    await new Promise((res, rej) => {
      const p = spawn('ffmpeg', ['-loglevel', 'error', '-y', '-f', 'image2pipe', '-i', 'pipe:0', '-frames:v', '1', '-vf', 'scale=192:192:force_original_aspect_ratio=decrease', '-f', 'image2', '-c:v', 'png', file + '.new'], { stdio: ['pipe', 'ignore', 'ignore'], timeout: 15000 })
      p.stdin.on('error', () => {}); p.on('error', rej)
      p.on('close', c => c ? rej(new HttpError(404, 'preview could not be read')) : res())
      p.stdin.end(pic)
    })
    fs.renameSync(file + '.new', file)
  })
  shrinking = job.catch(() => {}) // one at a time, to go easy on the printer
  return job.then(() => file)
}
function sendThumb(res, file) {
  const pic = fs.readFileSync(file)
  res.writeHead(200, { 'content-type': 'image/png', 'cache-control': 'private, max-age=604800', 'x-content-type-options': 'nosniff' })
  res.end(pic)
}

async function printerMedia(id, kind) {
  const h = (await command(321, { Id: [id] })).HistoryDetailList?.[0]
  let url = kind === 'thumbnail' ? h?.Thumbnail : h?.TimeLapseVideoUrl
  if (!url) throw new HttpError(404, 'not available')
  if (!/^https?:\/\//i.test(url)) url = `http://${url.startsWith(IP) ? url : `${IP}:3030/${url.replace(/^\/+/, '')}`}`
  if (new URL(url).hostname !== IP) throw new HttpError(502, 'printer returned an unexpected address')
  const r = await fetch(url, { redirect: 'error', signal: AbortSignal.timeout(120000) })
  if (!r.ok) throw new HttpError(502, `printer answered ${r.status}`)
  return r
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
    if (p === '/api/files') return json(res, 200, await fileList(u))
    if (p === '/api/files/thumbnail') {
      const f = u.searchParams.get('path')
      if (!isPath(f) || !library.get(f)?.preview) throw new HttpError(404, 'no preview')
      return sendThumb(res, library.thumb(f))
    }
    if (p === '/api/history') return json(res, 200, await history(u))
    const m = p.match(/^\/api\/history\/([\w-]{1,80})\/(thumbnail|timelapse)$/)
    if (m && m[2] === 'thumbnail') return sendThumb(res, await printThumb(m[1]))
    if (m) {
      const r = await printerMedia(m[1], 'timelapse')
      res.writeHead(200, { 'content-type': 'video/mp4', 'x-content-type-options': 'nosniff', 'content-disposition': `attachment; filename="timelapse-${m[1].slice(0, 8)}.mp4"` })
      return pipeline(Readable.fromWeb(r.body), res)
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
    if (p === '/metrics') { res.writeHead(200, { 'content-type': 'text/plain; version=0.0.4' }); return res.end(metrics()) }
    if (p === '/healthz') return json(res, 200, { ok: true, printerOnline: online })
    if (p === '/api/auth') return json(res, 200, { required: !!API_KEY })
  }
  if (req.method === 'POST') {
    // A custom header cannot be sent by another website without a CORS preflight, which is never granted here.
    if (req.headers['x-vatwatch'] !== '1') throw new HttpError(403, 'missing X-VatWatch: 1 header')
    if (API_KEY && !sameKey(req.headers['x-api-key'])) throw new HttpError(401, 'wrong or missing API key')
    if (p === '/api/auth/check') return json(res, 200, { ok: true })
    if (p === '/api/upload') return json(res, 202, await receive(req, u.searchParams.get('name')))
    const b = await body(req)
    if (p === '/api/upload/check') { checkUpload(b.name, Number(b.size) || 0); return json(res, 200, { ok: true }) }
    if (p === '/api/camera/reset') { await camera.reset(); return json(res, 200, { ok: true }) }
    if (p === '/api/print') { await startPrint(b.path); return json(res, 200, { ok: true }) }
    if (p === '/api/delete') {
      if (!isPath(b.path) || !isPlate(b.path)) throw new HttpError(400, 'pick a file from the list')
      if (summary().printing) throw new HttpError(409, 'not while a print is running')
      const r = await command(259, { FileList: [b.path], FolderList: [] })
      if (r.Ack) throw new HttpError(409, 'printer refused to delete it')
      if ((await listFiles()).some(f => f.path === b.path)) throw new HttpError(502, 'printer said yes, but the file is still there')
      library.remove(b.path); known.at = 0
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
  if (e instanceof HttpError) { if (req.method === 'POST') log(`refused ${req.url.split('?')[0]}: ${e.message}`) } else log('error:', req.method, req.url.split('?')[0], e.message)
  if (res.headersSent) return res.destroy()
  json(res, e.code >= 400 && e.code < 600 ? e.code : 500, { error: e instanceof HttpError ? e.message : 'something went wrong' }, e.code === 413 ? { connection: 'close' } : {})
  if (!req.complete && e.code !== 413) req.resume() // read the rest, because hanging up mid-send hides the reason from the browser
}))
server.requestTimeout = 0 // large uploads over slow Wi-Fi
server.listen(PORT, () => log(`VatWatch on :${PORT}, printer ${IP}`))
connectLoop()

for (const sig of ['SIGTERM', 'SIGINT']) process.on(sig, async () => {
  if (closing) return
  closing = true
  await camera.stop('app is shutting down')
  library.flush()
  fs.rmSync(TMP, { recursive: true, force: true })
  process.exit(0)
})
