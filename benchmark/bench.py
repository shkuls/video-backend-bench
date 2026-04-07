#!/usr/bin/env python3
"""
Video Backend Benchmark - Single-connection latency test.

Sends synthetic JPEG frames to each backend and measures per-frame
round-trip latency.

Usage:
    python bench.py [--fps 20] [--frames 100] [--servers python,rust,ts]
"""

import argparse
import asyncio
import struct
import time

import cv2
import numpy as np
import websockets
from tabulate import tabulate

SERVERS = {
    "Python": "ws://localhost:8080/ws",
    "Rust": "ws://localhost:8081/ws",
    "TypeScript": "ws://localhost:8082/ws",
}


def generate_test_frames(count: int, width: int = 640, height: int = 480) -> list[bytes]:
    """Generate synthetic JPEG frames with varying content."""
    frames = []
    for i in range(count):
        # Create gradient with frame number overlay
        img = np.zeros((height, width, 3), dtype=np.uint8)
        # Horizontal gradient
        img[:, :, 0] = np.tile(np.linspace(0, 255, width, dtype=np.uint8), (height, 1))
        # Vertical gradient
        img[:, :, 1] = np.tile(
            np.linspace(0, 255, height, dtype=np.uint8).reshape(-1, 1), (1, width)
        )
        # Shifting blue channel
        img[:, :, 2] = (i * 5) % 256

        cv2.putText(
            img, f"Frame {i}", (20, height // 2),
            cv2.FONT_HERSHEY_SIMPLEX, 2, (255, 255, 255), 3,
        )
        _, encoded = cv2.imencode(".jpg", img, [cv2.IMWRITE_JPEG_QUALITY, 60])
        frames.append(encoded.tobytes())
    return frames


def percentile(data: list[float], p: float) -> float:
    if not data:
        return 0.0
    sorted_data = sorted(data)
    idx = int(len(sorted_data) * p / 100)
    return sorted_data[min(idx, len(sorted_data) - 1)]


async def benchmark_server(
    name: str, url: str, frames: list[bytes], fps: int
) -> dict:
    """Run benchmark against a single server."""
    interval = 1.0 / fps
    latencies = []
    frames_sent = 0
    frames_received = 0
    errors = []

    try:
        async with websockets.connect(url, close_timeout=5, open_timeout=10) as ws:
            # Send config
            await ws.send('{"type":"config","effect":"edge","delay_ms":0}')

            send_times: dict[int, float] = {}

            async def sender():
                nonlocal frames_sent
                for i, frame_data in enumerate(frames):
                    seq_bytes = struct.pack("<Q", i)
                    await ws.send(seq_bytes + frame_data)
                    send_times[i] = time.monotonic()
                    frames_sent += 1
                    await asyncio.sleep(interval)

            async def receiver():
                nonlocal frames_received
                while frames_received < frames_sent or frames_sent == 0:
                    try:
                        msg = await asyncio.wait_for(ws.recv(), timeout=10)
                        if isinstance(msg, bytes) and len(msg) >= 8:
                            seq = struct.unpack("<Q", msg[:8])[0]
                            sent_at = send_times.get(seq)
                            if sent_at:
                                latency_ms = (time.monotonic() - sent_at) * 1000
                                latencies.append(latency_ms)
                            frames_received += 1
                        # Ignore text messages (metrics)
                    except asyncio.TimeoutError:
                        break

            # Run sender and receiver concurrently
            await asyncio.gather(sender(), receiver())

    except Exception as e:
        errors.append(str(e))

    return {
        "name": name,
        "frames_sent": frames_sent,
        "frames_received": frames_received,
        "dropped": frames_sent - frames_received,
        "latencies": latencies,
        "errors": errors,
    }


def print_results(results: list[dict]):
    """Print comparison table."""
    headers = ["Metric"]
    for r in results:
        headers.append(r["name"])

    rows = []

    # Frames
    rows.append(["Sent"] + [r["frames_sent"] for r in results])
    rows.append(["Received"] + [r["frames_received"] for r in results])
    rows.append(["Dropped"] + [r["dropped"] for r in results])

    # Latency
    for label, p in [("p50 (ms)", 50), ("p95 (ms)", 95), ("p99 (ms)", 99)]:
        rows.append(
            [label] + [f"{percentile(r['latencies'], p):.1f}" for r in results]
        )

    rows.append(
        ["Mean (ms)"]
        + [
            f"{sum(r['latencies']) / len(r['latencies']):.1f}"
            if r["latencies"]
            else "N/A"
            for r in results
        ]
    )
    rows.append(
        ["Max (ms)"]
        + [f"{max(r['latencies']):.1f}" if r["latencies"] else "N/A" for r in results]
    )

    print("\n" + tabulate(rows, headers=headers, tablefmt="grid"))


async def main():
    parser = argparse.ArgumentParser(description="Video backend benchmark")
    parser.add_argument("--fps", type=int, default=20, help="Target FPS (default: 20)")
    parser.add_argument(
        "--frames", type=int, default=100, help="Number of frames to send (default: 100)"
    )
    parser.add_argument(
        "--servers",
        type=str,
        default="python,rust,ts",
        help="Comma-separated server list",
    )
    args = parser.parse_args()

    # Map short names
    name_map = {
        "python": "Python",
        "rust": "Rust",
        "ts": "TypeScript",
        "typescript": "TypeScript",
    }
    server_names = [
        name_map.get(s.strip().lower(), s.strip()) for s in args.servers.split(",")
    ]

    print(f"Generating {args.frames} test frames...")
    frames = generate_test_frames(args.frames)
    print(f"Frame size: ~{len(frames[0]) / 1024:.1f} KB")
    print(f"Target FPS: {args.fps}")
    print()

    # Check which servers are reachable
    available = []
    for name in server_names:
        url = SERVERS.get(name)
        if not url:
            print(f"Unknown server: {name}")
            continue
        try:
            async with websockets.connect(url, open_timeout=3):
                available.append(name)
                print(f"  {name}: OK")
        except Exception:
            print(f"  {name}: UNREACHABLE (skipping)")

    if not available:
        print("\nNo servers available!")
        return

    # Run benchmarks
    results = []
    for name in available:
        print(f"\nBenchmarking {name}...")
        result = await benchmark_server(name, SERVERS[name], frames, args.fps)
        results.append(result)
        if result["errors"]:
            print(f"  Errors: {result['errors']}")
        else:
            print(
                f"  Sent={result['frames_sent']}, "
                f"Received={result['frames_received']}, "
                f"Dropped={result['dropped']}"
            )

    print_results(results)


if __name__ == "__main__":
    asyncio.run(main())
