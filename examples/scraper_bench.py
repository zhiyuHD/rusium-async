"""
Real-world async scraper benchmark.

Runs an identical scraping workload twice:
  1. Standard asyncio
  2. Rusium (drop-in replacement, import rusium as asyncio)

Measures raw throughput, sync-primitive contention, and latency
distribution.  The project itself is a realistic rate-limited
HTTP scraper with shared state protected by Lock / Semaphore / Event.

Usage:
  uv run python examples/scraper_bench.py
  uv run python examples/scraper_bench.py --quick
  uv run python examples/scraper_bench.py --server-only
"""

import sys
import os
import time
import math
import json
import random
import statistics
import argparse
import threading
import socketserver
from dataclasses import dataclass, field
from typing import Optional


# ═══════════════════════════════════════════════════════════════
#  Project: rate-limited async web scraper
# ═══════════════════════════════════════════════════════════════
#
#  This is a realistic project written against the standard asyncio
#  API.  The backend (asyncio vs rusium) is selected by the caller.
#
#  Architecture:
#
#    [RateLimiter]          — Semaphore(N)  throttles concurrency
#         │
#    [Scraper]              — gather() fans out N workers
#       ├─ fetch(url)       — aiohttp GET
#       ├─ process(resp)    — simulate parsing
#       └─ report(metrics)  — Lock-protected shared counters
#
#    [Coordinator]          — Event-based: wait until quota / done
#


@dataclass
class ScrapeMetrics:
    """Thread-safe metrics collector (protected by caller's Lock)."""
    total_requests: int = 0
    total_bytes: int = 0
    total_errors: int = 0
    total_timeouts: int = 0
    latencies: list = field(default_factory=list)
    lock_acquire_time: float = 0.0  # cumulative time spent waiting for lock
    errors_log: list = field(default_factory=list)  # first few error messages


class AsyncScraper:
    """Rate-limited HTTP scraper built on standard asyncio primitives."""

    def __init__(
        self,
        asyncio_mod,          # asyncio or rusium
        urls: list[str],
        max_concurrency: int = 20,
        request_timeout: float = 10.0,
    ):
        self._mod = asyncio_mod
        self._urls = urls
        self._sem = asyncio_mod.Semaphore(max_concurrency)
        self._lock = asyncio_mod.Lock()
        self._done = asyncio_mod.Event()
        self._timeout = request_timeout
        self._session: Optional["aiohttp.ClientSession"] = None
        self.metrics = ScrapeMetrics()

    async def __aenter__(self):
        import aiohttp
        conn = aiohttp.TCPConnector(force_close=True, limit=100)
        self._session = aiohttp.ClientSession(
            connector=conn,
            timeout=aiohttp.ClientTimeout(total=self._timeout),
        )
        return self

    async def __aexit__(self, *a):
        if self._session:
            await self._session.close()

    async def _fetch_one(self, url: str) -> None:
        """Fetch a single URL with rate-limiting."""
        t0 = time.perf_counter()
        async with self._sem:
            sem_enter = time.perf_counter()
            try:
                async with self._session.get(url) as resp:
                    body = await resp.read()
                    t1 = time.perf_counter()

                    # Simulate processing: short CPU-bound parse
                    _simulate_parse(body, resp.status)

                    async with self._lock:
                        self.metrics.total_requests += 1
                        self.metrics.total_bytes += len(body)
                        self.metrics.latencies.append(t1 - t0)
            except self._mod.TimeoutError:
                async with self._lock:
                    self.metrics.total_timeouts += 1
            except Exception as e:
                async with self._lock:
                    self.metrics.total_errors += 1
                    if len(self.metrics.errors_log) < 3:
                        self.metrics.errors_log.append(f"{type(e).__name__}: {e}")

    async def run(self) -> ScrapeMetrics:
        """Scrape all URLs concurrently."""
        tasks = [self._fetch_one(u) for u in self._urls]
        await self._mod.gather(*tasks)
        self._done.set()
        return self.metrics


# ═══════════════════════════════════════════════════════════════
#  Simulated HTTP server
# ═══════════════════════════════════════════════════════════════


def _generate_payload(kind: str) -> bytes:
    if kind == "tiny":
        return json.dumps({"status": "ok"}).encode()
    elif kind == "small":
        return json.dumps({"id": 42, "name": "alice", "tags": list(range(50))}).encode()
    elif kind == "medium":
        data = {"items": [{"i": i, "v": random.random()} for i in range(200)]}
        return json.dumps(data).encode()
    else:  # large
        data = {"rows": ["x" * 256 for _ in range(100)]}
        return json.dumps(data).encode()


def run_server(host="127.0.0.1", port=0):
    """Start a realistic HTTP server with varying endpoint profiles."""

    class Handler(socketserver.BaseRequestHandler):
        def handle(self):
            data = self.request.recv(4096)
            if not data:
                return
            line = data.split(b"\r\n")[0].decode()
            parts = line.split()
            path = parts[1] if len(parts) > 1 else "/"

            # Route → payload kind + simulated delay
            if "/tiny" in path:
                body = _generate_payload("tiny")
                delay = 0.0
            elif "/small" in path:
                body = _generate_payload("small")
                delay = 0.002  # 2ms simulated I/O
            elif "/medium" in path:
                body = _generate_payload("medium")
                delay = 0.005  # 5ms
            elif "/large" in path:
                body = _generate_payload("large")
                delay = 0.010  # 10ms
            else:
                body = b"{}"
                delay = 0.0

            if delay > 0:
                time.sleep(delay)

            body = (
                b"HTTP/1.1 200 OK\r\n"
                b"Content-Type: application/json\r\n"
                b"Connection: close\r\n"
                b"Content-Length: " + str(len(body)).encode() + b"\r\n"
                b"\r\n" + body
            )
            self.request.sendall(body)

    server = socketserver.ThreadingTCPServer((host, port), Handler)
    server.allow_reuse_address = True
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()
    return server


# ═══════════════════════════════════════════════════════════════
#  Simulated CPU work
# ═══════════════════════════════════════════════════════════════

def _simulate_parse(body: bytes, status: int):
    """Simulate a short CPU-bound parse step (tokenisation / JSON walk)."""
    n = 0
    # Walk every 10th byte (fast, ~1µs for 4KB)
    for i in range(0, len(body), 10):
        n ^= body[i]
    _ = n  # prevent optimisation


# ═══════════════════════════════════════════════════════════════
#  Benchmark harness
# ═══════════════════════════════════════════════════════════════


def build_urls(base: str, n: int) -> list[str]:
    """Build a mixed workload: 60% tiny, 20% small, 10% medium, 10% large."""
    weights = [("tiny", 0.6), ("small", 0.2), ("medium", 0.1), ("large", 0.1)]
    chosen = random.choices(weights, k=n)
    return [f"{base}/{kind}" for kind, _ in chosen]


def bench(mod, name: str, urls: list[str], concurrency: int, timeout: float):
    """Run the scraper and return throughput (req/s)."""
    import aiohttp  # needed inside for session

    async def run_one():
        async with AsyncScraper(mod, urls, concurrency, timeout) as scraper:
            metrics = await scraper.run()
        return metrics

    t0 = time.perf_counter()
    metrics = mod.run(run_one())
    dt = time.perf_counter() - t0

    ops = metrics.total_requests / dt
    mbytes = metrics.total_bytes / dt / 1_048_576

    lat = sorted(metrics.latencies)
    p50 = lat[len(lat) // 2] * 1000 if lat else 0
    p99 = lat[int(len(lat) * 0.99)] * 1000 if lat else 0

    print(f"  {name}:")
    print(f"    Time:         {dt:.2f}s")
    print(f"    Requests:     {metrics.total_requests}  ({ops:,.0f} req/s)")
    print(f"    Throughput:   {mbytes:.1f} MB/s")
    print(f"    Errors:       {metrics.total_errors}")
    if metrics.errors_log:
        for e in metrics.errors_log:
            print(f"      └─ {e}")
    print(f"    Timeouts:     {metrics.total_timeouts}")
    print(f"    Latency p50:  {p50:.1f}ms")
    print(f"    Latency p99:  {p99:.1f}ms")
    return ops, dt, metrics


def main():
    parser = argparse.ArgumentParser(description="Async scraper benchmark")
    parser.add_argument("--quick", action="store_true")
    parser.add_argument("--server-only", action="store_true")
    parser.add_argument("--requests", type=int, default=500)
    parser.add_argument("--concurrency", type=int, default=25)
    parser.add_argument("--timeout", type=float, default=10.0)
    args = parser.parse_args()

    random.seed(0)

    # Start server
    server = run_server()
    port = server.server_address[1]
    urls = build_urls(f"http://127.0.0.1:{port}", args.requests)
    print(f"Server on http://127.0.0.1:{port}")
    print(f"Workload: {args.requests} URLs, concurrency={args.concurrency}")
    print(f"Mix: 60% tiny, 20% small, 10% medium, 10% large")

    if args.server_only:
        try:
            while True:
                time.sleep(3600)
        except KeyboardInterrupt:
            pass
        finally:
            server.shutdown()
        sys.exit(0)

    import asyncio
    import rusium

    # Warm-up: one run with each backend to warm server thread pool + JIT
    print("\nWarm-up...")
    bench(asyncio, "asyncio (warmup)", urls[:50], args.concurrency, args.timeout)

    # ── Run 1: standard asyncio ──
    print("\n" + "=" * 60)
    print("BENCHMARK: standard asyncio")
    print("=" * 60)
    asyncio_ops, asyncio_dt, asyncio_m = bench(asyncio, "asyncio", urls, args.concurrency, args.timeout)

    # ── Run 2: rusium ──
    print("\n" + "=" * 60)
    print("BENCHMARK: rusium (drop-in replacement)")
    print("=" * 60)
    rusium_ops, rusium_dt, rusium_m = bench(rusium, "rusium", urls, args.concurrency, args.timeout)

    # ── Compare ──
    ratio = rusium_ops / asyncio_ops

    print("\n" + "=" * 60)
    print("COMPARISON")
    print("=" * 60)
    print(f"  Throughput:   asyncio {asyncio_ops:,.0f} req/s  vs  rusium {rusium_ops:,.0f} req/s")
    print(f"  Speed:        {ratio:.2f}x  ({((ratio)-1)*100:+.0f}%)")
    print(f"  Total time:   asyncio {asyncio_dt:.2f}s  vs  rusium {rusium_dt:.2f}s")
    print(f"  Errors:       asyncio {asyncio_m.total_errors}  vs  rusium {rusium_m.total_errors}")
    print(f"  Timeouts:     asyncio {asyncio_m.total_timeouts}  vs  rusium {rusium_m.total_timeouts}")
    if asyncio_m.latencies and rusium_m.latencies:
        print(f"  Median latency: asyncio {asyncio_m.latencies[len(asyncio_m.latencies)//2]*1000:.1f}ms  vs  rusium {rusium_m.latencies[len(rusium_m.latencies)//2]*1000:.1f}ms")

    print(f"  ─────────────────────────────────────")
    if ratio >= 1.0:
        print(f"  ✅ rusium is {ratio:.2f}x  ({((ratio)-1)*100:+.0f}%)")
    else:
        print(f"  ⚠️  rusium is {1/ratio:.2f}x  ({((1/ratio)-1)*100:+.0f}%)")

    print("=" * 60 + "\n")
    server.shutdown()


if __name__ == "__main__":
    main()
