/**
 * HLS-IOS Unified
 * - WebRTC multi-streamers/viewers (mesh) for realtime
 * - WebSocket ingest (MediaRecorder) -> ffmpeg -> HLS segments
 * - Unified Viewer at /viewer.html: stream list + WebRTC-first with HLS fallback
 */
const fs = require('fs');
const path = require('path');
const https = require('https');
const express = require('express');
const { Server } = require('socket.io');
const { spawn } = require('child_process');
const WebSocket = require('ws');

const app = express();
const STREAMS_DIR = path.join(__dirname, 'stream');
const CERT_PATH = path.join(__dirname, '192.168.0.106+2.pem');
const KEY_PATH  = path.join(__dirname, '192.168.0.106+2-key.pem');
const PORT = process.env.PORT ? Number(process.env.PORT) : 8443;

// CORS + range headers for HLS
app.use((req, res, next) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Range');
  next();
});

// Serve HLS with correct MIME
app.get(/.*\.m3u8$/, (req, res) => {
  const filePath = path.join(__dirname, req.path);
  if (!fs.existsSync(filePath)) return res.status(404).end();
  res.setHeader('Content-Type', 'application/vnd.apple.mpegurl');
  res.setHeader('Cache-Control', 'no-store');
  res.sendFile(filePath);
});
app.get(/.*\.ts$/, (req, res) => {
  const filePath = path.join(__dirname, req.path);
  if (!fs.existsSync(filePath)) return res.status(404).end();
  res.setHeader('Content-Type', 'video/mp2t');
  res.setHeader('Cache-Control', 'no-store');
  res.sendFile(filePath);
});

// Static assets
app.use('/webrtc', express.static(path.join(__dirname, 'webrtc')));
app.use('/stream', express.static(STREAMS_DIR));

// Unified viewer page
app.get('/viewer.html', (req, res) => res.sendFile(path.join(__dirname, 'viewer.html')));

// List streams
app.get('/streams', (req, res) => {
  const out = [];
  if (fs.existsSync(STREAMS_DIR)) {
    for (const name of fs.readdirSync(STREAMS_DIR)) {
      const p = path.join(STREAMS_DIR, name, 'master.m3u8');
      if (fs.existsSync(p)) out.push({ id: name, folder: name });
    }
  }
  res.json(out);
});

// Root -> unified viewer
app.get('/', (req, res) => res.redirect('/viewer.html'));

// HTTPS server
if (!fs.existsSync(CERT_PATH) || !fs.existsSync(KEY_PATH)) {
  console.error('❌ Missing cert.pem or key.pem in project root. See README for instructions.');
  process.exit(1);
}
const httpsServer = https.createServer({
  cert: fs.readFileSync(CERT_PATH),
  key: fs.readFileSync(KEY_PATH)
}, app);

// Socket.IO
const io = new Server(httpsServer, { cors: { origin: '*' } });

// --- WebSocket ingest for WebRTC->HLS (MediaRecorder chunks) ---
const wss = new WebSocket.Server({ server: httpsServer, path: '/ingest' });
const ingests = new Map(); // roomId -> { ff, stdin, mime }

const ffmpegPath = "C:\\Users\\FURTHER MARKET\\Desktop\\ffmpeg-7.1.1-full_build-shared\\ffmpeg-7.1.1-full_build-shared\\bin\\ffmpeg.exe";


function startFfmpegForRoom(roomId, mime) {
  const outDir = path.join(STREAMS_DIR, roomId);
  fs.mkdirSync(outDir, { recursive: true });
  const isMp4 = (mime || '').includes('mp4');
  const inputArgs = isMp4 ? ['-f', 'mp4', '-i', '-'] : ['-f', 'webm', '-i', '-'];
  const videoArgs = isMp4 ? ['-c:v', 'libx264', '-preset', 'ultrafast', '-tune', 'zerolatency','-g', '15', '-keyint_min', '15', '-sc_threshold', '0']
                            : ['-c:v', 'libx264', '-preset', 'ultrafast', '-tune', 'zerolatency','-g', '15', '-keyint_min', '15', '-sc_threshold', '0'];
  const audioArgs = ['-c:a', 'aac', '-ar', '44100', '-ac', '2', '-b:a', '128k'];
  const hlsArgs = [
    '-f', 'hls',
    '-hls_time', '0.5',
    '-hls_list_size', '3',
    '-hls_flags', 'delete_segments+append_list+independent_segments+omit_endlist+discont_start+program_date_time',
    //'-hls_segment_type', 'fmp4',
    //'-hls_fmp4_init_filename', 'init.mp4',
    //'-hls_part_size', '0.333',
    '-master_pl_name', 'master.m3u8',
    path.join(outDir, 'master.m3u8')
  ];
  const args = ['-hide_banner', '-loglevel', 'error', ...inputArgs, ...videoArgs, ...audioArgs, ...hlsArgs];
  const ff = spawn(ffmpegPath, args, { stdio: ['pipe', 'inherit', 'inherit'] });
  ff.on('exit', (code, sig) => console.log(`[ffmpeg][${roomId}] exited code=${code} sig=${sig}`));
  return ff;
}

wss.on('connection', (ws, req) => {
  const url = new URL(req.url, `https://${req.headers.host}`);
  const roomId = url.searchParams.get('roomId') || 'default';
  const mime = url.searchParams.get('mime') || '';
  console.log(`[ingest] connection room=${roomId} mime=${mime}`);

  let ffwrap = ingests.get(roomId);
  if (!ffwrap) {
    const ff = startFfmpegForRoom(roomId, mime);
    ffwrap = { ff, stdin: ff.stdin, mime };
    ingests.set(roomId, ffwrap);
  }
  ws.on('message', (data) => {
    try { ffwrap.stdin.write(data); }
    catch (e) { console.error(`[ingest][${roomId}] write error`, e); }
  });
  ws.on('close', () => {
    console.log(`[ingest] close room=${roomId}`);
    try { ffwrap.stdin.end(); } catch {}
    ingests.delete(roomId);
  });
});

// --- Socket.IO signaling (mesh) ---
const broadcasters = new Map(); // roomId -> broadcasterSocketId

io.on('connection', (socket) => {
  socket.on('join-as-broadcaster', (roomId) => {
    broadcasters.set(roomId, socket.id);
    socket.join(roomId);
    socket.emit('broadcaster-ready', { roomId });
    console.log(`[signal] broadcaster joined room=${roomId}`);
  });

  socket.on('join-as-viewer', (roomId) => {
    const bId = broadcasters.get(roomId);
    if (!bId) return socket.emit('no-broadcaster', { roomId });
    socket.join(roomId);
    io.to(bId).emit('viewer-joined', { viewerId: socket.id, roomId });
    console.log(`[signal] viewer joined room=${roomId} viewer=${socket.id}`);
  });

  socket.on('signal', ({ to, data }) => {
    io.to(to).emit('signal', { from: socket.id, data });
  });

  socket.on('disconnect', () => {
    for (const [roomId, bId] of broadcasters) {
      if (bId === socket.id) {
        broadcasters.delete(roomId);
        io.to(roomId).emit('broadcaster-left', { roomId });
        console.log(`[signal] broadcaster left room=${roomId}`);
      }
    }
  });
});

httpsServer.listen(PORT, '0.0.0.0', () => {
  const ip = (process.env.LAN_IP || '192.168.0.106');
  console.log(`HTTPS server: https://${ip}:${PORT}`);
  console.log(`Streamer: https://${ip}:${PORT}/webrtc/streamer.html`);
  console.log(`Unified Viewer: https://${ip}:${PORT}/viewer.html`);
});
