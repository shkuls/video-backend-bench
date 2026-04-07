# video-backend-bench

Real-time video streaming benchmark comparing **Python**, **Rust**, and **TypeScript** backends.

Webcam frames are streamed over WebSocket to all three backends simultaneously. Each backend applies identical image processing (edge detection, blur, grayscale, invert) and streams processed frames back. A browser-based frontend displays the three streams side-by-side with live FPS, latency, and dropped frame metrics.

**The key differentiator:** The Rust backend implements bounded-channel backpressure -- under high load, it drops old frames to stay real-time, while Python and TypeScript process every frame sequentially and fall increasingly behind.

## Architecture

```
Browser (getUserMedia)
  |
  |--- WebSocket ---> Python  (FastAPI + OpenCV)    :8080
  |--- WebSocket ---> Rust    (Axum + image crate)  :8081
  |--- WebSocket ---> TypeScript (Bun + sharp)      :8082
  |
  v
Side-by-side display with live metrics overlay
```

## Protocol

**Binary messages** (frames):
- `[8 bytes: frame_seq u64 LE][JPEG bytes]`
- Same format in both directions

**Text messages** (control/metrics):
- Client -> Server: `{"type":"config", "effect":"edge|grayscale|blur|invert", "delay_ms": 0}`
- Server -> Client: `{"type":"metrics", "fps_in":N, "fps_out":N, "dropped":N, "avg_process_ms":N}`

## Stack Comparison

| | Python | Rust | TypeScript |
|---|---|---|---|
| Framework | FastAPI | Axum + Tokio | Bun.serve |
| Image Processing | OpenCV | image + imageproc | sharp |
| Backpressure | None (sequential) | Bounded mpsc(2) | None (sequential) |
| Port | 8080 | 8081 | 8082 |

## Setup

### Python Backend
```bash
cd backend-py
python -m venv venv && source venv/bin/activate
pip install -r requirements.txt
python main.py
```

### Rust Backend
```bash
cd backend-rs
cargo run --release
```

### TypeScript Backend
```bash
cd backend-ts
bun install
bun run start
```

### Frontend
Open `frontend/index.html` in a browser (or serve it with any static file server). Grant webcam access when prompted.

### Benchmark Tools
```bash
cd benchmark
pip install -r requirements.txt

# Single-connection latency test
python bench.py --fps 20 --frames 100

# Concurrent load test
python loadtest.py --connections 20 --fps 20 --duration 10
```

## Effects

All backends implement four effects:
- **Edge Detection** -- Canny (Python/Rust) / Laplacian (TypeScript)
- **Grayscale** -- Convert to grayscale
- **Blur** -- Gaussian blur
- **Invert** -- Color inversion

## Expected Results

Under **normal load** (15-20 FPS): All three backends perform similarly.

Under **high load** (30+ FPS or multiple connections):
- **Rust** drops old frames, maintains bounded latency, video stays real-time
- **Python/TypeScript** process every frame, latency grows, video falls behind real-time

This demonstrates the practical impact of backpressure in real-time streaming systems.

## License

MIT
