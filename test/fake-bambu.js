// Pretend Bambu X2D for testing without hardware. Run: node test/fake-bambu.js  (access code 12345678)
// LIVEVIEW=off reports the camera as switched off, STATE=IDLE|PAUSE|FINISH|FAILED changes the print state.
import tls from 'node:tls'
import dgram from 'node:dgram'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import crypto from 'node:crypto'
import { execFileSync, spawn } from 'node:child_process'

const CODE = '12345678', SERIAL = '20P0TEST0000001', RTSP_PORT = 8322, RTP_PORT = 18554
const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'fake-bambu-')), f = n => path.join(dir, n)
execFileSync('openssl', ['req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '2', '-subj', `/CN=${SERIAL}`, '-keyout', f('key.pem'), '-out', f('cert.pem')], { stdio: 'ignore' })
const cert = { key: fs.readFileSync(f('key.pem')), cert: fs.readFileSync(f('cert.pem')), maxVersion: 'TLSv1.2' }
process.on('exit', () => { ff.kill(); fs.rmSync(dir, { recursive: true, force: true }) })
for (const s of ['SIGTERM', 'SIGINT']) process.on(s, () => process.exit(0))

// ---- MQTT: a full report when asked, then only what changed
let layer = 40
const total = 200, state = process.env.STATE || 'RUNNING'
const moving = () => ({ layer_num: layer, mc_percent: Math.floor(100 * layer / total), mc_remaining_time: total - layer })
const full = () => ({
  command: 'push_status', gcode_state: state, subtask_name: 'Benchy', gcode_file: '/data/Metadata/plate_1.gcode', total_layer_num: total, ...moving(),
  gcode_start_time: String(Math.floor(Date.now() / 1000) - 3600), stg_cur: 0, print_error: 0, bed_temper: 55, nozzle_temper: 220,
  device: { bed: { info: { temp: (55 << 16) | 54 } }, ctc: { info: { temp: 38 } }, extruder: { state: 0x12, info: [{ id: 0, temp: 30 }, { id: 1, temp: (220 << 16) | 219 }] } },
  ipcam: { timelapse: 'enable', rtsp_url: process.env.LIVEVIEW === 'off' ? 'disable' : `rtsps://127.0.0.1:${RTSP_PORT}/streaming/live/1` },
})
const packet = (type, body) => { const n = body.length; return Buffer.concat([Buffer.from(n < 128 ? [type, n] : n < 16384 ? [type, n % 128 | 128, n >> 7] : [type, n % 128 | 128, (n >> 7) % 128 | 128, n >> 14]), body]) }
const text = s => { const b = Buffer.from(s); return Buffer.concat([Buffer.from([b.length >> 8, b.length & 255]), b]) }
const watching = new Set()
const send = (s, o) => s.write(packet(0x30, Buffer.concat([text(`device/${SERIAL}/report`), Buffer.from(JSON.stringify(o))])))
tls.createServer(cert, s => {
  s.on('error', () => {}); s.on('close', () => watching.delete(s))
  s.on('data', d => {
    for (let i = 0; i < d.length;) {
      let n = 0, k = 1
      do n += (d[i + k] & 127) << 7 * (k - 1); while (d[i + k++] & 128)
      const body = d.subarray(i + k, i + k + n), type = d[i] >> 4
      i += k + n
      if (type === 1) { const ok = body.includes(text(CODE)) && body.includes(text('bblp')); s.write(Buffer.from([0x20, 2, 0, ok ? 0 : 5])); if (!ok) s.end() }
      if (type === 8) { if (!body.includes(`device/${SERIAL}/report`)) return s.end(); s.write(Buffer.from([0x90, 3, body[0], body[1], 0])); watching.add(s) }
      if (type === 12) s.write(Buffer.from([0xd0, 0]))
      if (type === 3) {
        const m = JSON.parse(body.subarray(2 + body.readUInt16BE(0)))
        if (m.pushing) send(s, { print: full() })
        if (m.info) send(s, { info: { command: 'get_version', module: [{ name: 'ota', sw_ver: '01.03.00.00', product_name: 'Bambu Lab X2D' }] } })
      }
    }
  })
}).listen(8883, '127.0.0.1')
setInterval(() => { if (state === 'RUNNING' && layer < total) layer++; for (const s of watching) send(s, { print: { command: 'push_status', msg: 1, ...moving(), device: { extruder: { info: [{ id: 1, temp: (220 << 16) | 221 }] } } } }) }, 2000)

// ---- RTSPS: one viewer at a time, digest login, and timestamps that jump by hours like the real feed
const rtp = dgram.createSocket('udp4').bind(RTP_PORT, '127.0.0.1')
const ff = spawn('ffmpeg', ['-loglevel', 'error', '-re', '-f', 'lavfi', '-i', 'testsrc2=size=1920x1080:rate=15', '-c:v', 'libx264', '-preset', 'ultrafast', '-tune', 'zerolatency', '-g', '15', '-pix_fmt', 'yuv420p', '-bsf:v', 'dump_extra', '-f', 'rtp', '-payload_type', '96', `rtp://127.0.0.1:${RTP_PORT}`], { stdio: ['ignore', 'ignore', 'inherit'] })
const SDP = 'v=0\r\no=- 0 0 IN IP4 127.0.0.1\r\ns=live\r\nt=0 0\r\nm=video 0 RTP/AVP 96\r\na=rtpmap:96 H264/90000\r\na=fmtp:96 packetization-mode=1\r\na=control:track1\r\n'
const md5 = s => crypto.createHash('md5').update(s).digest('hex')
let viewer = null, sent = 0
rtp.on('message', d => {
  if (!viewer?.playing || viewer.writableLength > 4e6) return
  if (sent++ > 400) d.writeUInt32BE((d.readUInt32BE(4) + 90000 * 7200) >>> 0, 4)
  viewer.write(Buffer.concat([Buffer.from([0x24, 0, d.length >> 8, d.length & 255]), d]))
})
tls.createServer(cert, s => {
  if (viewer) { console.log('camera: refused a second viewer'); return s.destroy() }
  viewer = s; sent = 0; console.log('camera: viewer connected')
  s.on('error', () => {}); s.on('close', () => { viewer = null; console.log('camera: viewer gone') })
  let buf = Buffer.alloc(0)
  s.on('data', d => {
    buf = Buffer.concat([buf, d])
    while (buf.length) {
      if (buf[0] === 0x24) { if (buf.length < 4 || buf.length < 4 + buf.readUInt16BE(2)) return; buf = buf.subarray(4 + buf.readUInt16BE(2)); continue }
      const end = buf.indexOf('\r\n\r\n')
      if (end < 0) return
      const req = buf.subarray(0, end).toString(), [method, url] = req.split(' '), seq = req.match(/CSeq: *(\d+)/i)?.[1]
      buf = buf.subarray(end + 4)
      const reply = (code, extra = '', body = '') => s.write(`RTSP/1.0 ${code}\r\nCSeq: ${seq}\r\n${extra}${body ? `Content-Length: ${body.length}\r\n` : ''}\r\n${body}`)
      if (!url.startsWith(`rtsps://127.0.0.1:${RTSP_PORT}/streaming/live/1`)) { console.log('camera: wrong address', url); reply('404 Not Found'); continue }
      if (method === 'OPTIONS') { reply('200 OK', 'Public: OPTIONS, DESCRIBE, SETUP, PLAY, TEARDOWN\r\n'); continue }
      const a = Object.fromEntries([...(req.match(/^Authorization: Digest (.*)$/im)?.[1] || '').matchAll(/(\w+)="([^"]*)"/g)].map(m => [m[1], m[2]]))
      if (a.response !== md5(`${md5(`bblp:live:${CODE}`)}:n1:${md5(`${method}:${a.uri}`)}`)) { reply('401 Unauthorized', 'WWW-Authenticate: Digest realm="live", nonce="n1"\r\n'); continue }
      if (method === 'DESCRIBE') reply('200 OK', `Content-Base: rtsps://127.0.0.1:${RTSP_PORT}/streaming/live/1/\r\nContent-Type: application/sdp\r\n`, SDP)
      else if (method === 'SETUP') reply('200 OK', 'Transport: RTP/AVP/TCP;unicast;interleaved=0-1\r\nSession: 1\r\n')
      else { reply('200 OK', 'Session: 1\r\n'); if (method === 'PLAY') s.playing = true; if (method === 'TEARDOWN') { console.log('camera: session ended properly'); s.end() } }
    }
  })
}).listen(RTSP_PORT, '127.0.0.1')
console.log('fake X2D ready')
