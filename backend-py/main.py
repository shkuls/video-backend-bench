import asyncio
import json
import logging
import struct
import time

import cv2
import numpy as np
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("video-bench-py")

app = FastAPI(title="Video Benchmark - Python")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# --- Frame processing functions ---

def apply_edge(frame: np.ndarray) -> np.ndarray:
    gray = cv2.cvtColor(frame, cv2.COLOR_BGR2GRAY)
    edges = cv2.Canny(gray, 100, 200)
    return cv2.cvtColor(edges, cv2.COLOR_GRAY2BGR)


def apply_grayscale(frame: np.ndarray) -> np.ndarray:
    gray = cv2.cvtColor(frame, cv2.COLOR_BGR2GRAY)
    return cv2.cvtColor(gray, cv2.COLOR_GRAY2BGR)


def apply_blur(frame: np.ndarray) -> np.ndarray:
    return cv2.GaussianBlur(frame, (15, 15), 0)


def apply_invert(frame: np.ndarray) -> np.ndarray:
    return cv2.bitwise_not(frame)


EFFECTS = {
    "edge": apply_edge,
    "grayscale": apply_grayscale,
    "blur": apply_blur,
    "invert": apply_invert,
}


def process_frame(jpeg_bytes: bytes, effect: str) -> bytes:
    arr = np.frombuffer(jpeg_bytes, dtype=np.uint8)
    frame = cv2.imdecode(arr, cv2.IMREAD_COLOR)
    if frame is None:
        return jpeg_bytes

    fn = EFFECTS.get(effect, apply_edge)
    result = fn(frame)

    _, encoded = cv2.imencode(".jpg", result, [cv2.IMWRITE_JPEG_QUALITY, 80])
    return encoded.tobytes()


# --- WebSocket handler ---

@app.get("/")
async def health():
    return {"status": "ok", "backend": "python"}


@app.websocket("/ws")
async def ws_handler(websocket: WebSocket):
    await websocket.accept()
    logger.info("WebSocket connected")

    effect = "edge"
    delay_ms = 0
    frames_in = 0
    frames_out = 0
    processing_times: list[float] = []
    last_metrics_time = time.monotonic()

    try:
        while True:
            message = await websocket.receive()

            if "text" in message:
                try:
                    data = json.loads(message["text"])
                    if data.get("type") == "config":
                        effect = data.get("effect", effect)
                        delay_ms = data.get("delay_ms", delay_ms)
                        logger.info(f"Config updated: effect={effect}, delay_ms={delay_ms}")
                except json.JSONDecodeError:
                    pass
                continue

            if "bytes" in message:
                raw = message["bytes"]
                if len(raw) < 8:
                    continue

                frame_seq = raw[:8]
                jpeg_bytes = raw[8:]
                frames_in += 1

                if delay_ms > 0:
                    await asyncio.sleep(delay_ms / 1000.0)

                t0 = time.monotonic()
                result_bytes = process_frame(jpeg_bytes, effect)
                proc_ms = (time.monotonic() - t0) * 1000.0
                processing_times.append(proc_ms)

                await websocket.send_bytes(frame_seq + result_bytes)
                frames_out += 1

                # Send metrics every ~1 second
                now = time.monotonic()
                elapsed = now - last_metrics_time
                if elapsed >= 1.0:
                    avg_proc = (
                        sum(processing_times) / len(processing_times)
                        if processing_times
                        else 0
                    )
                    metrics = {
                        "type": "metrics",
                        "fps_in": round(frames_in / elapsed, 1),
                        "fps_out": round(frames_out / elapsed, 1),
                        "queue_depth": 0,
                        "dropped": 0,
                        "avg_process_ms": round(avg_proc, 2),
                    }
                    await websocket.send_text(json.dumps(metrics))
                    frames_in = 0
                    frames_out = 0
                    processing_times.clear()
                    last_metrics_time = now

    except WebSocketDisconnect:
        logger.info("WebSocket disconnected")
    except Exception as e:
        logger.error(f"WebSocket error: {e}")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8080)
