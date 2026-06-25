"""Benchmark: rusium._compat vs stdlib asyncio.

Each benchmark runs inside a single event loop to measure real throughput.
Usage: uv run python bench_compare.py
"""
import time, sys

N_SLEEP0 = 50000
N_SLEEP_MS = 500
N_TASK = 500
N_GATHER = 200
N_SEM = 500
N_LOCK = 500

def bench_rusium():
    from rusium._compat import run, sleep, create_task, gather, Semaphore, Lock

    async def main():
        # ── sleep(0) throughput ──
        t0 = time.perf_counter()
        for _ in range(N_SLEEP0):
            await sleep(0)
        t1 = time.perf_counter()
        total = t1 - t0
        print(f"  {'sleep(0)':30s} {N_SLEEP0/total:>10.0f} ops/s  {total/N_SLEEP0*1e6:>8.2f} µs/op")

        # ── sleep(0.001) latency ──
        t0 = time.perf_counter()
        for _ in range(N_SLEEP_MS):
            await sleep(0.001)
        t1 = time.perf_counter()
        total = t1 - t0
        print(f"  {'sleep(0.001)':30s} {N_SLEEP_MS/total:>10.0f} ops/s  {total/N_SLEEP_MS*1e6:>8.2f} µs/op")

        # ── Task create + await ──
        async def noop():
            return 1
        t0 = time.perf_counter()
        for _ in range(N_TASK):
            t = create_task(noop())
            await t
        t1 = time.perf_counter()
        total = t1 - t0
        print(f"  {'Task create+await':30s} {N_TASK/total:>10.0f} ops/s  {total/N_TASK*1e6:>8.2f} µs/op")

        # ── gather(10) ──
        async def dummy():
            return 0
        t0 = time.perf_counter()
        for _ in range(N_GATHER):
            await gather(*[dummy() for _ in range(10)])
        t1 = time.perf_counter()
        total = t1 - t0
        print(f"  {'gather(10)':30s} {N_GATHER/total:>10.0f} ops/s  {total/N_GATHER*1e6:>8.2f} µs/op")

        # ── Semaphore(50) ──
        sem = Semaphore(50)
        async def use_sem():
            async with sem:
                return 1
        t0 = time.perf_counter()
        tasks = [create_task(use_sem()) for _ in range(N_SEM)]
        await gather(*tasks)
        t1 = time.perf_counter()
        total = t1 - t0
        print(f"  {'Semaphore(50) ' + str(N_SEM) + ' ops':30s} {N_SEM/total:>10.0f} ops/s  {total/N_SEM*1e6:>8.2f} µs/op")

        # ── Lock contention ──
        lock = Lock()
        async def use_lock():
            async with lock:
                return 1
        t0 = time.perf_counter()
        tasks = [create_task(use_lock()) for _ in range(N_LOCK)]
        await gather(*tasks)
        t1 = time.perf_counter()
        total = t1 - t0
        print(f"  {'Lock ' + str(N_LOCK) + ' ops':30s} {N_LOCK/total:>10.0f} ops/s  {total/N_LOCK*1e6:>8.2f} µs/op")

    run(main())

def bench_stdlib():
    import asyncio

    async def main():
        # ── sleep(0) throughput ──
        t0 = time.perf_counter()
        for _ in range(N_SLEEP0):
            await asyncio.sleep(0)
        t1 = time.perf_counter()
        total = t1 - t0
        print(f"  {'sleep(0)':30s} {N_SLEEP0/total:>10.0f} ops/s  {total/N_SLEEP0*1e6:>8.2f} µs/op")

        # ── sleep(0.001) latency ──
        t0 = time.perf_counter()
        for _ in range(N_SLEEP_MS):
            await asyncio.sleep(0.001)
        t1 = time.perf_counter()
        total = t1 - t0
        print(f"  {'sleep(0.001)':30s} {N_SLEEP_MS/total:>10.0f} ops/s  {total/N_SLEEP_MS*1e6:>8.2f} µs/op")

        # ── Task create + await ──
        async def noop():
            return 1
        t0 = time.perf_counter()
        for _ in range(N_TASK):
            t = asyncio.create_task(noop())
            await t
        t1 = time.perf_counter()
        total = t1 - t0
        print(f"  {'Task create+await':30s} {N_TASK/total:>10.0f} ops/s  {total/N_TASK*1e6:>8.2f} µs/op")

        # ── gather(10) ──
        async def dummy():
            return 0
        t0 = time.perf_counter()
        for _ in range(N_GATHER):
            await asyncio.gather(*[dummy() for _ in range(10)])
        t1 = time.perf_counter()
        total = t1 - t0
        print(f"  {'gather(10)':30s} {N_GATHER/total:>10.0f} ops/s  {total/N_GATHER*1e6:>8.2f} µs/op")

        # ── Semaphore(50) ──
        sem = asyncio.Semaphore(50)
        async def use_sem():
            async with sem:
                return 1
        t0 = time.perf_counter()
        tasks = [asyncio.create_task(use_sem()) for _ in range(N_SEM)]
        await asyncio.gather(*tasks)
        t1 = time.perf_counter()
        total = t1 - t0
        print(f"  {'Semaphore(50) ' + str(N_SEM) + ' ops':30s} {N_SEM/total:>10.0f} ops/s  {total/N_SEM*1e6:>8.2f} µs/op")

        # ── Lock contention ──
        lock = asyncio.Lock()
        async def use_lock():
            async with lock:
                return 1
        t0 = time.perf_counter()
        tasks = [asyncio.create_task(use_lock()) for _ in range(N_LOCK)]
        await asyncio.gather(*tasks)
        t1 = time.perf_counter()
        total = t1 - t0
        print(f"  {'Lock ' + str(N_LOCK) + ' ops':30s} {N_LOCK/total:>10.0f} ops/s  {total/N_LOCK*1e6:>8.2f} µs/op")

    asyncio.run(main())

if __name__ == "__main__":
    print("=" * 70)
    print("RusiumAsync vs stdlib asyncio 性能对比")
    print("Platform:", sys.platform, "Python:", sys.version.split()[0])
    print("Each test runs inside a single event loop")
    print("=" * 70)

    print("\n▌ RusiumAsync (rusium._compat)")
    bench_rusium()

    print("\n▌ stdlib asyncio")
    bench_stdlib()

    print("\n" + "=" * 70)
    print("完成")
