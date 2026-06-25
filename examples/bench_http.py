"""
rusium + aiohttp 真实 HTTP 压测

用 aiohttp 的 HTTP 客户端（运行在 rusium 事件循环上），
对比 rusium 和标准 asyncio 在高并发 HTTP 请求场景下的性能。

      ┌─────────────┐
      │  rusium.run() │  ← RusiumEventLoop (epoll + PyWakerQueue)
      ├─────────────┤
      │ aiohttp      │  ← HTTP client, calls get_running_loop()
      ├─────────────┤
      │ TCP Socket   │  ← asyncio.Transport (via RusiumEventLoop)
      └─────────────┘

用法：
  uv run python examples/bench_http.py
  uv run python examples/bench_http.py --quick
  uv run python examples/bench_http.py --server-only
"""

import sys
import time
import statistics
import threading
import socketserver
import argparse

# ─── Tiny HTTP server ───────────────────────────────────

def start_server(host="127.0.0.1", port=0):
    """Start a multi-threaded HTTP server."""

    class Handler(socketserver.BaseRequestHandler):
        def handle(self):
            self.request.recv(4096)
            body = b'{"ok": true}'
            resp = (
                b"HTTP/1.1 200 OK\r\n"
                b"Connection: close\r\n"
                b"Content-Length: " + str(len(body)).encode() + b"\r\n"
                b"\r\n" + body
            )
            self.request.sendall(resp)

    server = socketserver.ThreadingTCPServer((host, port), Handler)
    server.allow_reuse_address = True
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()
    return server


# ─── Benchmarks ─────────────────────────────────────────

N = 200  # concurrent requests per round


def bench_rusium(url, rounds=7):
    """aiohttp on rusium event loop."""
    import aiohttp
    import rusium

    times = []
    for _ in range(rounds):
        async def run_one():
            conn = aiohttp.TCPConnector(force_close=True, limit=100)
            async with aiohttp.ClientSession(connector=conn) as s:
                tasks = [s.get(url) for _ in range(N)]
                for t in tasks:
                    async with t as resp:
                        await resp.read()
        t0 = time.perf_counter()
        rusium.run(run_one())
        times.append(time.perf_counter() - t0)

    def stats(t):
        return statistics.mean(t), statistics.stdev(t) if len(t) > 1 else 0

    m, s = stats(times)
    ops = N / m
    print(f"  rusium + aiohttp: {m*1000:.1f}±{s*1000:.1f}ms  {ops:,.0f} req/s")
    return m


def bench_asyncio(url, rounds=7):
    """aiohttp on asyncio event loop."""
    import aiohttp
    import asyncio

    times = []
    for _ in range(rounds):
        async def run_one():
            conn = aiohttp.TCPConnector(force_close=True, limit=100)
            async with aiohttp.ClientSession(connector=conn) as s:
                tasks = [s.get(url) for _ in range(N)]
                for t in tasks:
                    async with t as resp:
                        await resp.read()
        t0 = time.perf_counter()
        asyncio.run(run_one())
        times.append(time.perf_counter() - t0)

    def stats(t):
        return statistics.mean(t), statistics.stdev(t) if len(t) > 1 else 0

    m, s = stats(times)
    ops = N / m
    print(f"  asyncio + aiohttp: {m*1000:.1f}±{s*1000:.1f}ms  {ops:,.0f} req/s")
    return m


# ─── Main ───────────────────────────────────────────────

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--quick", action="store_true")
    parser.add_argument("--server-only", action="store_true")
    args = parser.parse_args()

    rounds = 1 if args.quick else 7
    server = start_server()
    port = server.server_address[1]
    url = f"http://127.0.0.1:{port}/bench"

    print(f"HTTP server on port {port}")
    print(f"Concurrent requests: {N} × {rounds} rounds")

    if args.server_only:
        try:
            while True:
                time.sleep(3600)
        except KeyboardInterrupt:
            pass
        finally:
            server.shutdown()
        sys.exit(0)

    print("=" * 60)
    print("rusium + aiohttp vs asyncio + aiohttp")
    print("=" * 60)

    rt = bench_rusium(url, rounds=rounds)
    at = bench_asyncio(url, rounds=rounds)
    ratio = at / rt

    print(f"\n  Speed: {ratio:.2f}x  ({((ratio)-1)*100:+.0f}%)")
    print("=" * 60)
    server.shutdown()
