import { processFrame, type Effect } from "./processing";

interface ConnectionState {
  effect: Effect;
  delayMs: number;
  framesIn: number;
  framesOut: number;
  processingTimes: number[];
  lastMetricsTime: number;
}

const wsStates = new WeakMap<object, ConnectionState>();

function getState(ws: object): ConnectionState {
  let state = wsStates.get(ws);
  if (!state) {
    state = {
      effect: "edge",
      delayMs: 0,
      framesIn: 0,
      framesOut: 0,
      processingTimes: [],
      lastMetricsTime: performance.now(),
    };
    wsStates.set(ws, state);
  }
  return state;
}

const server = Bun.serve({
  port: 8082,
  hostname: "0.0.0.0",

  fetch(req, server) {
    const url = new URL(req.url);

    if (url.pathname === "/ws") {
      if (server.upgrade(req)) return undefined;
      return new Response("WebSocket upgrade failed", { status: 400 });
    }

    if (url.pathname === "/") {
      return Response.json({ status: "ok", backend: "typescript" });
    }

    return new Response("Not Found", { status: 404 });
  },

  websocket: {
    open(ws) {
      console.log("WebSocket connected");
      getState(ws);
    },

    async message(ws, message) {
      const state = getState(ws);

      // Text message = config
      if (typeof message === "string") {
        try {
          const data = JSON.parse(message);
          if (data.type === "config") {
            state.effect = data.effect || state.effect;
            state.delayMs = data.delay_ms ?? state.delayMs;
            console.log(
              `Config updated: effect=${state.effect}, delay_ms=${state.delayMs}`
            );
          }
        } catch {}
        return;
      }

      // Binary message = frame
      const buf = Buffer.from(message);
      if (buf.length < 8) return;

      const frameSeq = buf.subarray(0, 8);
      const jpegBytes = buf.subarray(8);
      state.framesIn++;

      if (state.delayMs > 0) {
        await Bun.sleep(state.delayMs);
      }

      const t0 = performance.now();
      try {
        const result = await processFrame(Buffer.from(jpegBytes), state.effect);
        const procMs = performance.now() - t0;
        state.processingTimes.push(procMs);

        const response = Buffer.concat([frameSeq, result]);
        ws.sendBinary(response);
        state.framesOut++;
      } catch (err) {
        console.error("Frame processing error:", err);
        return;
      }

      // Send metrics every ~1 second
      const now = performance.now();
      const elapsed = (now - state.lastMetricsTime) / 1000;
      if (elapsed >= 1.0) {
        const avgProc =
          state.processingTimes.length > 0
            ? state.processingTimes.reduce((a, b) => a + b, 0) /
              state.processingTimes.length
            : 0;
        const metrics = {
          type: "metrics",
          fps_in: +(state.framesIn / elapsed).toFixed(1),
          fps_out: +(state.framesOut / elapsed).toFixed(1),
          queue_depth: 0,
          dropped: 0,
          avg_process_ms: +avgProc.toFixed(2),
        };
        ws.sendText(JSON.stringify(metrics));
        state.framesIn = 0;
        state.framesOut = 0;
        state.processingTimes = [];
        state.lastMetricsTime = now;
      }
    },

    close(ws) {
      console.log("WebSocket disconnected");
    },
  },
});

console.log(`TypeScript video backend listening on http://localhost:${server.port}`);
