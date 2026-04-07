const BACKENDS = {
  python: { url: "ws://localhost:8080/ws", label: "Python" },
  rust:   { url: "ws://localhost:8081/ws", label: "Rust" },
  ts:     { url: "ws://localhost:8082/ws", label: "TypeScript" },
};

const RESOLUTIONS = {
  "480":  { w: 640,  h: 480 },
  "720":  { w: 1280, h: 720 },
  "1080": { w: 1920, h: 1080 },
};

// --- State ---
let streaming = false;
let stressMode = false;
let frameSeq = 0;
const sendTimestamps = new Map(); // frameSeq -> timestamp
let captureCanvas, captureCtx, videoEl;
let currentResolution = "480";

const backends = {};
for (const [key, cfg] of Object.entries(BACKENDS)) {
  backends[key] = {
    ws: null,
    connected: false,
    canvas: document.getElementById(`canvas-${key}`),
    ctx: document.getElementById(`canvas-${key}`).getContext("2d"),
    graphCanvas: document.getElementById(`graph-${key}`),
    graphCtx: document.getElementById(`graph-${key}`).getContext("2d"),
    statusDot: document.getElementById(`status-${key}`),
    lastRecvSeq: -1,
    framesReceived: 0,
    framesSent: 0,
    framesDropped: 0,
    latencies: [],        // rolling window for avg display
    latencyHistory: [],   // full history for sparkline (last 120 points = ~60s at 2/sec)
    serverMetrics: null,
    lastFpsTime: performance.now(),
    fpsCount: 0,
    currentFps: 0,
  };
}

// --- Controls ---
const effectEl = document.getElementById("effect");
const resolutionEl = document.getElementById("resolution");
const fpsEl = document.getElementById("fps");
const qualityEl = document.getElementById("quality");
const delayEl = document.getElementById("delay");
const startBtn = document.getElementById("start-btn");
const stressBtn = document.getElementById("stress-btn");

fpsEl.addEventListener("input", () => {
  document.getElementById("fps-val").textContent = fpsEl.value;
});
qualityEl.addEventListener("input", () => {
  document.getElementById("quality-val").textContent = qualityEl.value + "%";
});
delayEl.addEventListener("input", () => {
  document.getElementById("delay-val").textContent = delayEl.value + "ms";
});
resolutionEl.addEventListener("change", () => {
  currentResolution = resolutionEl.value;
  updateCaptureResolution();
});

effectEl.addEventListener("change", broadcastConfig);
delayEl.addEventListener("change", broadcastConfig);

// --- Webcam ---
async function initWebcam() {
  videoEl = document.getElementById("webcam");
  const stream = await navigator.mediaDevices.getUserMedia({
    video: { width: { ideal: 1920 }, height: { ideal: 1080 }, frameRate: { ideal: 60 } },
  });
  videoEl.srcObject = stream;
  await videoEl.play();

  captureCanvas = document.createElement("canvas");
  updateCaptureResolution();
  captureCtx = captureCanvas.getContext("2d");
}

function updateCaptureResolution() {
  if (!captureCanvas) return;
  const res = RESOLUTIONS[currentResolution];
  captureCanvas.width = res.w;
  captureCanvas.height = res.h;
  captureCtx = captureCanvas.getContext("2d");
}

// --- Stress Mode ---
function toggleStress() {
  stressMode = !stressMode;
  if (stressMode) {
    stressBtn.textContent = "STRESS ON";
    stressBtn.className = "btn-stress active";
    // Crank everything up
    fpsEl.value = 120;
    document.getElementById("fps-val").textContent = "120";
    delayEl.value = 100;
    document.getElementById("delay-val").textContent = "100ms";
    resolutionEl.value = "720";
    currentResolution = "720";
    updateCaptureResolution();
    broadcastConfig();
  } else {
    stressBtn.textContent = "STRESS";
    stressBtn.className = "btn-stress";
    // Reset to normal
    fpsEl.value = 20;
    document.getElementById("fps-val").textContent = "20";
    delayEl.value = 0;
    document.getElementById("delay-val").textContent = "0ms";
    resolutionEl.value = "480";
    currentResolution = "480";
    updateCaptureResolution();
    broadcastConfig();
  }
}

// --- WebSocket ---
function connectBackend(key) {
  const state = backends[key];
  const cfg = BACKENDS[key];

  if (state.ws) {
    state.ws.close();
    state.ws = null;
  }

  state.statusDot.className = "status-dot connecting";
  const ws = new WebSocket(cfg.url);
  ws.binaryType = "arraybuffer";

  ws.onopen = () => {
    state.connected = true;
    state.ws = ws;
    state.statusDot.className = "status-dot connected";
    broadcastConfig();
  };

  ws.onmessage = (event) => {
    if (typeof event.data === "string") {
      try {
        const metrics = JSON.parse(event.data);
        if (metrics.type === "metrics") {
          state.serverMetrics = metrics;
        }
      } catch {}
      return;
    }

    // Binary message = processed frame
    const buf = event.data;
    if (buf.byteLength < 8) return;

    const view = new DataView(buf);
    const seqLo = view.getUint32(0, true);
    const seqHi = view.getUint32(4, true);
    const seq = seqLo + seqHi * 0x100000000;

    // Calculate latency
    const sentAt = sendTimestamps.get(seq);
    if (sentAt !== undefined) {
      const latency = performance.now() - sentAt;
      state.latencies.push(latency);
      if (state.latencies.length > 60) state.latencies.shift();
      sendTimestamps.delete(seq);
    }

    // Detect dropped frames (gaps in returned sequence)
    if (state.lastRecvSeq >= 0 && seq > state.lastRecvSeq + 1) {
      state.framesDropped += (seq - state.lastRecvSeq - 1);
    }
    state.lastRecvSeq = seq;
    state.framesReceived++;

    // Track FPS
    state.fpsCount++;
    const now = performance.now();
    const fpsElapsed = now - state.lastFpsTime;
    if (fpsElapsed >= 1000) {
      state.currentFps = (state.fpsCount / fpsElapsed) * 1000;
      state.fpsCount = 0;
      state.lastFpsTime = now;
    }

    // Render frame
    const jpegBytes = new Uint8Array(buf, 8);
    const blob = new Blob([jpegBytes], { type: "image/jpeg" });
    createImageBitmap(blob).then((bmp) => {
      state.ctx.drawImage(bmp, 0, 0, state.canvas.width, state.canvas.height);
      bmp.close();
    });
  };

  ws.onclose = () => {
    state.connected = false;
    state.ws = null;
    state.statusDot.className = "status-dot";
    if (streaming) {
      setTimeout(() => connectBackend(key), 2000);
    }
  };

  ws.onerror = () => {
    state.statusDot.className = "status-dot";
  };
}

function broadcastConfig() {
  const config = {
    type: "config",
    effect: effectEl.value,
    delay_ms: parseInt(delayEl.value, 10),
  };
  const msg = JSON.stringify(config);
  for (const state of Object.values(backends)) {
    if (state.ws && state.connected) {
      state.ws.send(msg);
    }
  }
}

// --- Frame capture and send ---
// Use setInterval for high FPS (rAF caps at 60)
let sendIntervalId = null;
let lastSendTime = 0;

function startSendLoop() {
  stopSendLoop();
  const targetFps = parseInt(fpsEl.value, 10);
  const interval = 1000 / targetFps;

  if (targetFps > 60) {
    // Use setInterval for >60 FPS
    sendIntervalId = setInterval(() => {
      if (!streaming) return;
      sendFrame();
    }, interval);
  } else {
    // Use rAF with throttle for <=60 FPS
    lastSendTime = 0;
    requestAnimationFrame(captureLoop);
  }
}

function stopSendLoop() {
  if (sendIntervalId) {
    clearInterval(sendIntervalId);
    sendIntervalId = null;
  }
}

function captureLoop() {
  if (!streaming) return;

  const targetFps = parseInt(fpsEl.value, 10);
  if (targetFps > 60) return; // switched to setInterval

  const now = performance.now();
  const targetInterval = 1000 / targetFps;

  if (now - lastSendTime >= targetInterval) {
    lastSendTime = now;
    sendFrame();
  }

  requestAnimationFrame(captureLoop);
}

// Track frames sent per backend
let globalFramesSent = 0;

function sendFrame() {
  if (!videoEl || videoEl.readyState < 2) return;

  const res = RESOLUTIONS[currentResolution];
  captureCtx.drawImage(videoEl, 0, 0, res.w, res.h);

  const quality = parseInt(qualityEl.value, 10) / 100;
  captureCanvas.toBlob(
    (blob) => {
      if (!blob || !streaming) return;

      const seq = frameSeq++;
      sendTimestamps.set(seq, performance.now());
      globalFramesSent++;

      // Clean old timestamps
      if (sendTimestamps.size > 1000) {
        const cutoff = performance.now() - 15000;
        for (const [k, v] of sendTimestamps) {
          if (v < cutoff) sendTimestamps.delete(k);
        }
      }

      blob.arrayBuffer().then((jpegBuf) => {
        const msg = new ArrayBuffer(8 + jpegBuf.byteLength);
        const view = new DataView(msg);
        view.setUint32(0, seq & 0xFFFFFFFF, true);
        view.setUint32(4, Math.floor(seq / 0x100000000), true);
        new Uint8Array(msg, 8).set(new Uint8Array(jpegBuf));

        for (const [key, state] of Object.entries(backends)) {
          if (state.ws && state.connected) {
            state.ws.send(msg);
            state.framesSent++;
          }
        }
      });
    },
    "image/jpeg",
    quality
  );
}

// --- Latency sparkline graph ---
function drawLatencyGraph(key) {
  const state = backends[key];
  const canvas = state.graphCanvas;
  const ctx = state.graphCtx;

  // Resize canvas to actual display size
  const rect = canvas.parentElement.getBoundingClientRect();
  canvas.width = rect.width;
  canvas.height = 60;

  const history = state.latencyHistory;
  if (history.length < 2) return;

  ctx.clearRect(0, 0, canvas.width, canvas.height);

  // Find max for scaling (at least 50ms so low values don't fill the graph)
  const maxLat = Math.max(50, ...history);

  // Background
  ctx.fillStyle = "rgba(0, 0, 0, 0.5)";
  ctx.fillRect(0, 0, canvas.width, canvas.height);

  // Threshold lines
  ctx.strokeStyle = "rgba(255, 193, 7, 0.3)";
  ctx.setLineDash([4, 4]);
  const y50 = canvas.height - (50 / maxLat) * canvas.height;
  ctx.beginPath(); ctx.moveTo(0, y50); ctx.lineTo(canvas.width, y50); ctx.stroke();

  if (maxLat > 100) {
    ctx.strokeStyle = "rgba(233, 69, 96, 0.3)";
    const y100 = canvas.height - (100 / maxLat) * canvas.height;
    ctx.beginPath(); ctx.moveTo(0, y100); ctx.lineTo(canvas.width, y100); ctx.stroke();
  }
  ctx.setLineDash([]);

  // Draw latency line
  const step = canvas.width / (history.length - 1);
  ctx.beginPath();
  ctx.moveTo(0, canvas.height - (history[0] / maxLat) * canvas.height);

  for (let i = 1; i < history.length; i++) {
    const x = i * step;
    const y = canvas.height - (history[i] / maxLat) * canvas.height;
    ctx.lineTo(x, y);
  }

  ctx.strokeStyle = key === "rust" ? "#28a745" : key === "python" ? "#e94560" : "#ffc107";
  ctx.lineWidth = 2;
  ctx.stroke();

  // Fill under line
  ctx.lineTo(canvas.width, canvas.height);
  ctx.lineTo(0, canvas.height);
  ctx.closePath();
  ctx.fillStyle = key === "rust" ? "rgba(40,167,69,0.15)" : key === "python" ? "rgba(233,69,96,0.15)" : "rgba(255,193,7,0.15)";
  ctx.fill();

  // Max label
  ctx.fillStyle = "#a0a0c0";
  ctx.font = "10px monospace";
  ctx.fillText(`${maxLat.toFixed(0)}ms`, 4, 12);
}

// --- Metrics update ---
function updateMetrics() {
  for (const [key, state] of Object.entries(backends)) {
    // FPS out
    const fpsOutEl = document.getElementById(`fps-out-${key}`);
    fpsOutEl.textContent = state.currentFps.toFixed(1);
    fpsOutEl.className = "metric-value" +
      (state.currentFps < 10 ? " bad" : state.currentFps < 15 ? " warn" : "");

    // Avg latency
    const latencyEl = document.getElementById(`latency-${key}`);
    let avgLat = 0;
    if (state.latencies.length > 0) {
      avgLat = state.latencies.reduce((a, b) => a + b, 0) / state.latencies.length;
      latencyEl.textContent = avgLat.toFixed(0) + " ms";
      latencyEl.className = "metric-value" +
        (avgLat > 100 ? " bad" : avgLat > 50 ? " warn" : "");
    } else {
      latencyEl.textContent = "--";
      latencyEl.className = "metric-value";
    }

    // Max latency (from recent window)
    const latMaxEl = document.getElementById(`latency-max-${key}`);
    if (state.latencies.length > 0) {
      const maxLat = Math.max(...state.latencies);
      latMaxEl.textContent = maxLat.toFixed(0) + " ms";
      latMaxEl.className = "metric-value" +
        (maxLat > 200 ? " bad" : maxLat > 100 ? " warn" : "");
    } else {
      latMaxEl.textContent = "--";
      latMaxEl.className = "metric-value";
    }

    // Dropped
    const droppedEl = document.getElementById(`dropped-${key}`);
    droppedEl.textContent = state.framesDropped.toString();
    droppedEl.className = "metric-value" + (state.framesDropped > 0 ? " warn" : "");

    // Server processing time
    const processEl = document.getElementById(`process-${key}`);
    if (state.serverMetrics) {
      processEl.textContent = state.serverMetrics.avg_process_ms.toFixed(1) + " ms";
    } else {
      processEl.textContent = "--";
    }

    // Pending (sent - received = frames still in flight / queued)
    const pendingEl = document.getElementById(`pending-${key}`);
    const pending = state.framesSent - state.framesReceived - state.framesDropped;
    const pendingClamped = Math.max(0, pending);
    pendingEl.textContent = pendingClamped.toString();
    pendingEl.className = "metric-value" +
      (pendingClamped > 50 ? " bad" : pendingClamped > 10 ? " warn" : "");

    // Push to latency history for sparkline
    state.latencyHistory.push(avgLat);
    if (state.latencyHistory.length > 120) state.latencyHistory.shift();

    // Draw sparkline
    drawLatencyGraph(key);
  }
}

setInterval(updateMetrics, 500);

// --- FPS slider live update for send loop ---
let prevFps = 20;
setInterval(() => {
  const currentFps = parseInt(fpsEl.value, 10);
  if (currentFps !== prevFps && streaming) {
    prevFps = currentFps;
    startSendLoop();
  }
}, 300);

// --- Start/Stop ---
function toggleStream() {
  if (streaming) {
    streaming = false;
    startBtn.textContent = "Start";
    startBtn.className = "btn-start";
    stopSendLoop();
    for (const state of Object.values(backends)) {
      if (state.ws) state.ws.close();
    }
  } else {
    streaming = true;
    startBtn.textContent = "Stop";
    startBtn.className = "btn-start active";
    frameSeq = 0;
    globalFramesSent = 0;
    sendTimestamps.clear();

    // Reset metrics
    for (const state of Object.values(backends)) {
      state.lastRecvSeq = -1;
      state.framesReceived = 0;
      state.framesSent = 0;
      state.framesDropped = 0;
      state.latencies = [];
      state.latencyHistory = [];
      state.serverMetrics = null;
      state.fpsCount = 0;
      state.currentFps = 0;
    }

    for (const key of Object.keys(BACKENDS)) {
      connectBackend(key);
    }
    startSendLoop();
  }
}

// --- Init ---
initWebcam().catch((err) => {
  console.error("Webcam error:", err);
  alert("Could not access webcam. Please allow camera access and reload.");
});
