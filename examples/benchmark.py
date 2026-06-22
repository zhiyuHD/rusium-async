"""
RusiumAsync 性能压测
====================
测试项目：
  1. sleep 延迟     —— TimerWheel 精度
  2. sleep 吞吐     —— sleep(0) ops/s
  3. defer 吞吐     —— ThreadPool 空函数
  4. defer CPU 密集  —— fib(5000) 耗时
  5. defer 错误传播

用法：
  python examples/benchmark.py              # 完整
  python examples/benchmark.py --quick      # 快速版
"""

import rusium
import time
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

WARMUP = 100

def fmt(n):
    if n >= 1_000_000:
        return f"{n/1_000_000:.1f}M"
    if n >= 1_000:
        return f"{n/1_000:.1f}K"
    return str(n)

def section(title):
    print(f"\n{'='*60}")
    print(f"  {title}")
    print(f"{'='*60}")

def row(*cols, widths=(32, 10, 10, 10)):
    print("  ".join(f"{str(c):{w}}" for c, w in zip(cols, widths)))

# ─── sleep 延迟 ────────────────────────────────────────────────

async def sleep_n(n, dur):
    total = 0.0
    for _ in range(n):
        t0 = time.monotonic()
        await rusium.sleep(dur)
        total += time.monotonic() - t0
    return total

def run_sleep_latency():
    section("1. sleep 延迟")
    row("测项", "样本", "总耗时", "均值")
    row("─" * 32, "─" * 10, "─" * 10, "─" * 14)

    cases = [("sleep(0)", 0, 2000), ("sleep(0.001)", 0.001, 200),
             ("sleep(0.01)", 0.01, 200), ("sleep(0.1)", 0.1, 50)]
    for label, dur, n in cases:
        total = rusium.run(sleep_n(n, dur))
        avg_ms = (total / n) * 1000
        row(f"{label} ×{fmt(n)}", fmt(n), f"{total:.3f}s", f"{avg_ms:.3f}ms")

# ─── sleep 吞吐 ────────────────────────────────────────────────

async def sleep_loop(duration):
    done = 0
    t0 = time.monotonic()
    while time.monotonic() - t0 < duration:
        await rusium.sleep(0)
        done += 1
    return done

def run_sleep_throughput():
    section("2. sleep(0) 吞吐 (ops/s)")
    row("耗时", "完成数", "吞吐")
    row("─" * 10, "─" * 10, "─" * 14)

    for dur in [1, 2]:
        done = rusium.run(sleep_loop(dur))
        row(f"{dur}s", fmt(done), f"{fmt(int(done/dur))}/s")

# ─── defer 吞吐 ────────────────────────────────────────────────

def _noop():
    pass

async def defer_noop_loop(n):
    for _ in range(n):
        await rusium.defer(_noop)

def run_defer_noop():
    section("3. defer 吞吐 (空函数)")
    row("测项", "样本", "总耗时", "吞吐")
    row("─" * 32, "─" * 10, "─" * 10, "─" * 14)

    for n in [100, 500, 2000]:
        t0 = time.monotonic()
        rusium.run(defer_noop_loop(n))
        dt = time.monotonic() - t0
        row(f"defer(noop) ×{fmt(n)}", fmt(n), f"{dt:.3f}s", f"{fmt(int(n/dt))}/s")

# ─── defer CPU 密集 ────────────────────────────────────────────

def _fib(n):
    a, b = 0, 1
    for _ in range(n):
        a, b = b, a + b
    return a

async def defer_fib_loop(n, fib_n):
    for _ in range(n):
        await rusium.defer(_fib, fib_n)

def run_defer_fib():
    section("4. defer CPU 密集 (fib(N))")
    row("测项", "样本", "总耗时", "均值")
    row("─" * 32, "─" * 10, "─" * 10, "─" * 14)

    fib_n = 10000
    t0 = time.monotonic()
    rusium.run(defer_fib_loop(1, fib_n))
    total = time.monotonic() - t0
    row(f"defer(fib({fib_n})) ×1", "1", f"{total:.3f}s", f"{total*1000:.1f}ms")

    for n in [10, 50]:
        t0 = time.monotonic()
        rusium.run(defer_fib_loop(n, 5000))
        total = time.monotonic() - t0
        avg = (total / n) * 1000
        row(f"defer(fib5000) ×{fmt(n)}", fmt(n), f"{total:.3f}s", f"{avg:.1f}ms")

# ─── defer + 回调 ──────────────────────────────────────────────

async def defer_cb_test():
    results = []
    for i in range(10):
        r = await rusium.defer(lambda x: x * 2, i, callback=lambda v: results.append(v))
        assert r == i * 2, f"结果错误: {r} != {i*2}"
    assert results == [0, 2, 4, 6, 8, 10, 12, 14, 16, 18], f"回调结果错误: {results}"
    return True

def run_defer_cb():
    section("5. defer + callback 正确性验证")
    ok = rusium.run(defer_cb_test())
    print(f"  10 次 defer + callback: {'✓' if ok else '✗'}")

# ─── defer 错误 ────────────────────────────────────────────────

async def defer_err_test():
    for expr, expected in [
        (lambda: 1/0, ZeroDivisionError),
        (lambda: [][1], IndexError),
        (lambda: int("x"), ValueError),
    ]:
        try:
            await rusium.defer(expr)
            print(f"  错误: 期望 {expected.__name__} 未抛出", flush=True)
            return False
        except expected:
            pass
    return True

def run_defer_err():
    section("6. defer 错误传播")
    ok = rusium.run(defer_err_test())
    print(f"  3 种异常传播: {'✓' if ok else '✗'}")

# ─── 混合 ──────────────────────────────────────────────────────

async def mixed_worker(dur, do_fib):
    await rusium.sleep(dur)
    if do_fib:
        return await rusium.defer(_fib, 2000)

async def mixed_loop(n):
    for i in range(n):
        await mixed_worker(0, i % 3 == 0)

def run_mixed():
    section("7. 混合负载 (sleep + defer)")
    for n in [50, 200]:
        t0 = time.monotonic()
        rusium.run(mixed_loop(n))
        dt = time.monotonic() - t0
        row(f"混合 ×{fmt(n)}", fmt(n), f"{dt:.3f}s", f"{fmt(int(n/dt))}/s")

# ─── main ──────────────────────────────────────────────────────

def main():
    quick = "--quick" in sys.argv

    print(f"\n  RusiumAsync 性能压测  (Python {sys.version.split()[0]})")
    print(f"  预热 {WARMUP} 次…")

    rusium.run(sleep_n(WARMUP, 0))
    rusium.run(defer_noop_loop(min(WARMUP, 20)))

    run_sleep_latency()
    run_sleep_throughput()
    run_defer_noop()
    run_defer_fib()

    if not quick:
        run_defer_cb()
        run_defer_err()
        run_mixed()

    print(f"\n{'='*60}")
    print("  压测完成")
    print(f"{'='*60}\n")

if __name__ == "__main__":
    main()
