#!/usr/bin/env python3
"""
Video Backend Load Test - Multiple concurrent WebSocket connections.

Measures throughput, latency distribution, and dropped frames under
concurrent load.

Usage:
    python loadtest.py [--connections 20] [--fps 20] [--duration 10]
                       [--servers python,rust,ts]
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


def generate_test_frame(width: int = 640, height: int = 480) -> bytes:
    """Generate a single synthetic JPEG frame."""
    img = np.random.randint(0, 256, (height, width, 3), dtype=np.uint8)
    _, encoded = cv2.imencode(".jpg", img, [cv2.IMWRITE_JPEG_QUALITY, 60])
    return encoded.tobytes()


def percentile(data: list[float], p: float) -> float:
    if not data:
        return 0.0
    sorted_data = sorted(data)
    idx = int(len(sorted_data) * p / 100)
    return sorted_data[min(idx, len(sorted_data) - 1)]


async def run_client(
    client_id: int,
    url: str,
    frame_data: bytes,
    fps: int,
    duration: float,
    semaphore: asyncio.Semaphore,
) -> dict:
    """Run a single client connection for the specified duration."""
    latencies = []
    frames_sent = 0
    frames_received = 0
    errors = []

    async with semaphore:
        try:
            async with websockets.connect(
                url, close_timeout=5, open_timeout=10
            ) as ws:
                await ws.send('{"type":"config","effect":"edge","delay_ms":0}')

                send_times: dict[int, float] = {}
                interval = 1.0 / fps
                end_time = time.monotonic() + duration
                seq = client_id * 1_000_000  # Unique seq space per client

                async def sender():
                    nonlocal frames_sent, seq
                    while time.monotonic() < end_time:
                        seq_bytes = struct.pack("<Q", seq)
                        send_times[seq] = time.monotonic()
                        await ws.send(seq_bytes + frame_data)
                        frames_sent += 1
                        seq += 1
                        await asyncio.sleep(interval)

                async def receiver():
                    nonlocal frames_received
                    while time.monotonic() < end_time + 5:  # Extra 5s drain
                        try:
                            msg = await asyncio.wait_for(ws.recv(), timeout=3)
                            if isinstance(msg, bytes) and len(msg) >= 8:
                                s = struct.unpack("<Q", msg[:8])[0]
                                sent_at = send_times.get(s)
                                if sent_at:
                                    latencies.append(
                                        (time.monotonic() - sent_at) * 1000
                                    )
                                    del send_times[s]
                                frames_received += 1
                        except asyncio.TimeoutError:
                            if time.monotonic() > end_time + 2:
                                break
                        except Exception:
                            break

                await asyncio.gather(sender(), receiver())

        except Exception as e:
            errors.append(str(e))

    return {
        "client_id": client_id,
        "frames_sent": frames_sent,
        "frames_received": frames_received,
        "latencies": latencies,
        "errors": errors,
    }


async def load_test_server(
    name: str,
    url: str,
    frame_data: bytes,
    connections: int,
    fps: int,
    duration: float,
) -> dict:
    """Run load test against a single server."""
    semaphore = asyncio.Semaphore(min(connections, 200))
    t0 = time.monotonic()

    tasks = [
        run_client(i, url, frame_data, fps, duration, semaphore)
        for i in range(connections)
    ]
    results = await asyncio.gather(*tasks)
    elapsed = time.monotonic() - t0

    # Aggregate
    all_latencies = []
    total_sent = 0
    total_received = 0
    total_errors = []

    for r in results:
        all_latencies.extend(r["latencies"])
        total_sent += r["frames_sent"]
        total_received += r["frames_received"]
        total_errors.extend(r["errors"])

    return {
        "name": name,
        "connections": connections,
        "elapsed": elapsed,
        "total_sent": total_sent,
        "total_received": total_received,
        "dropped": total_sent - total_received,
        "latencies": all_latencies,
        "throughput": total_received / elapsed if elapsed > 0 else 0,
        "errors": total_errors,
        "error_count": len(total_errors),
    }


def print_results(results: list[dict]):
    """Print comparison table."""
    headers = ["Metric"]
    for r in results:
        headers.append(r["name"])

    rows = [
        ["Connections"] + [r["connections"] for r in results],
        ["Wall time (s)"] + [f"{r['elapsed']:.1f}" for r in results],
        ["Frames sent"] + [r["total_sent"] for r in results],
        ["Frames received"] + [r["total_received"] for r in results],
        ["Dropped"] + [r["dropped"] for r in results],
        ["Throughput (frames/s)"] + [f"{r['throughput']:.1f}" for r in results],
        ["Errors"] + [r["error_count"] for r in results],
    ]

    for label, p in [("Latency p50 (ms)", 50), ("Latency p95 (ms)", 95), ("Latency p99 (ms)", 99)]:
        rows.append(
            [label] + [f"{percentile(r['latencies'], p):.1f}" for r in results]
        )

    rows.append(
        ["Latency max (ms)"]
        + [f"{max(r['latencies']):.1f}" if r["latencies"] else "N/A" for r in results]
    )

    print("\n" + tabulate(rows, headers=headers, tablefmt="grid"))


async def main():
    parser = argparse.ArgumentParser(description="Video backend load test")
    parser.add_argument(
        "--connections", type=int, default=20, help="Concurrent connections (default: 20)"
    )
    parser.add_argument("--fps", type=int, default=20, help="FPS per client (default: 20)")
    parser.add_argument(
        "--duration", type=float, default=10, help="Test duration in seconds (default: 10)"
    )
    parser.add_argument(
        "--servers",
        type=str,
        default="python,rust,ts",
        help="Comma-separated server list",
    )
    args = parser.parse_args()

    name_map = {
        "python": "Python",
        "rust": "Rust",
        "ts": "TypeScript",
        "typescript": "TypeScript",
    }
    server_names = [
        name_map.get(s.strip().lower(), s.strip()) for s in args.servers.split(",")
    ]

    print("Generating test frame...")
    frame_data = generate_test_frame()
    print(f"Frame size: ~{len(frame_data) / 1024:.1f} KB")
    print(
        f"Config: {args.connections} connections, {args.fps} FPS each, "
        f"{args.duration}s duration"
    )
    print()

    # Check servers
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

    results = []
    for name in available:
        print(f"\nLoad testing {name}...")
        result = await load_test_server(
            name, SERVERS[name], frame_data, args.connections, args.fps, args.duration
        )
        results.append(result)
        print(
            f"  Throughput: {result['throughput']:.1f} frames/s, "
            f"Dropped: {result['dropped']}, "
            f"Errors: {result['error_count']}"
        )
        await asyncio.sleep(2)  # Cool down between servers

    print_results(results)


if __name__ == "__main__":
    asyncio.run(main())
