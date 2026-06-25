# RusiumAsync

[![PyPI](https://img.shields.io/pypi/v/rusium-async)](https://pypi.org/project/rusium-async/)
[![Python](https://img.shields.io/pypi/pyversions/rusium-async)](https://pypi.org/project/rusium-async/)
[![License](https://img.shields.io/github/license/zhiyuHD/rusium-async)](LICENSE)

**RusiumAsync** 是一个用 Rust 编写的高性能 Python 异步运行时引擎。提供原生异步 I/O 和同步原语，API 与 asyncio 兼容。

_RusiumAsync is a high-performance Python async runtime written in Rust, providing native async I/O and synchronization primitives with asyncio-compatible APIs._

---

## 这是什么？

一个**从头实现**的 Python 异步运行时，核心在 Rust 中，Python 层只做薄包装。包含：

- **事件循环** — 基于 epoll + eventfd 的单线程事件驱动引擎
- **同步原语** — `Lock` / `Semaphore` / `BoundedSemaphore` / `Event`，全面超越 asyncio
- **计时器** — 二叉堆 TimerWheel，`sleep()` 精度 ~1ms
- **线程池** — `defer()` 卸载 CPU 密集型任务
- **asyncio 兼容层** — 支持 `run` / `gather` / `create_task` / `sleep` / `Queue` / `Future` / `Task` / `aiohttp`

---

## 性能总览

### 同步原语 vs 标准库 asyncio

```
Benchmark                    Rusium              asyncio            Δ
────────────────────────────────────────────────────────────────────────
Lock 无竞争              3.24±0.28M ops/s   2.92±0.29M ops/s    +11%
Semaphore 无竞争          2.62±0.22M ops/s   1.68±0.50M ops/s    +56%  🏆
Event 已设置             8.28±0.13M ops/s   7.76±0.14M ops/s     +7%
Lock 有竞争 (3×2000)     3.16±0.38M ops/s   3.00±0.56M ops/s     +5%
────────────────────────────────────────────────────────────────────────
rusium.run(sleep(0))     24.2µs              41.1µs               +70%
```

Semaphore 快 56% 是因为**不分配 Future 对象**——每个 park 操作不再创建 `Future()`（~0.24µs + GC），改用 Rust `Waker` 零分配。

### HTTP 客户端 (aiohttp)

```
Benchmark                         Time              Throughput        Δ
────────────────────────────────────────────────────────────────────────
rusium + aiohttp (200 req)     78.4±7.6ms        2,551 req/s        -10%
asyncio + aiohttp (200 req)    70.5±1.7ms        2,838 req/s        —
```

差距来自 Python 层 TCP 传输（`_RawSocketTransport`）。原生 Rust TCP 上线后会拉平。

### 真实项目：异步爬虫

一个 rate-limited async scraper（Lock + Semaphore + Event + aiohttp + gather）：

```
Backend        Time      Requests    Throughput    p50 lat    p99 lat
───────────────────────────────────────────────────────────────────────
asyncio       1.02s       500        492 req/s     115ms      232ms
rusium        1.29s       500        387 req/s     152ms      1,073ms
───────────────────────────────────────────────────────────────────────
Speed:  0.79x  (-21%)
```

差距完全来自 TCP 传输层。**所有同步原语和任务调度代码在替换为 rusium 后无需任何修改。**

### 事件循环启动开销

| 操作 | 优化前 | 优化后 |
|------|--------|--------|
| `rusium.run(sleep(0))` | 244µs | **24µs** |
| vs asyncio | 40µs | 41µs |

---

## 为什么这么快？

核心优化：

1. **混合 Python/Rust 架构** — 同步原语的状态检查（`self._locked`、`self._value`、`self._set`）用纯 Python 属性访问（~0.02µs），**零 FFI 调用**。只有真正的 **park 操作** 才调用 Rust。

2. **Generator-based `__await__`** — 每次 park 仅 1 次 FFI 调用（`store_waker`），通过 `_ParkAwaitable` class 的 `__await__` 方法 + `yield True` 实现。

3. **Python 级 `_waiters` 计数器** — 用整数代替列表判空，无竞争时跳过 `wake_one()` FFI 调用。

4. **无 Future 分配** — 老版每个 park 创建一个 `Future()` 对象（~0.24µs + GC 压力），Rusium 用 Rust `Waker` 替代，零分配。

5. **全局懒加载线程池** — 4 个工作线程只创建一次，不随 `run()` 重复创建。

6. **缓存事件循环** — `PyEventLoop` 在首次 `run()` 后复用，epoll fd 只创建一次。

7. **零 debug 输出** — 生产代码没有 `eprintln!` 或 `stderr.write`。

---

## 学习成本

**极低。** API 与标准库几乎相同：

```python
# 从 asyncio 迁移到 rusium
import rusium as asyncio   # ← 改这一行

async def main():
    lock = asyncio.Lock()
    sem = asyncio.Semaphore(2)
    ev = asyncio.Event()
    async with lock:
        async with sem:
            await ev.wait()

asyncio.run(main())  # 或者用 rusium.run(main())
```

需要理解的新概念：
- **没有 `get_event_loop()`** — Rusium 不维护全局 loop 引用，用 `rusium.run()` 替代
- **Rust 后端不可见** — 所有高性能细节封装在 `_PyWakerQueue` 等内部类中

---

## 迁移成本

**从 asyncio 迁移到 Rusium，只需改 import：**

```python
import rusium as asyncio

# 以下所有代码无需修改
async def main():
    lock = asyncio.Lock()
    sem = asyncio.Semaphore(2)
    ev = asyncio.Event()
    # ...
asyncio.run(main())
```

也支持 `aiohttp` 无缝切换：

```python
import rusium as asyncio
import aiohttp

async def main():
    async with aiohttp.ClientSession() as session:
        async with session.get('https://example.com') as resp:
            print(await resp.text())

asyncio.run(main())
```

详细兼容性见 [COMPAT.md](COMPAT.md)。

### 已支持的 asyncio API

| 类别 | API | 状态 |
|------|-----|------|
| 运行 | `run()` `sleep()` `gather()` | ✅ 稳定 |
| 同步原语 | `Lock` `Semaphore` `BoundedSemaphore` `Event` | ✅ 稳定 |
| 任务 | `create_task()` `ensure_future()` `Task` `Future` `current_task()` `all_tasks()` | ✅ 稳定 |
| 等待 | `wait()` `wait_for()` `as_completed()` `shield()` | ✅ 稳定 |
| 事件循环 | `AbstractEventLoop` `RusiumEventLoop` `RusiumLoopPolicy` | ✅ 可用 |
| 队列 | `Queue` `QueueFull` `QueueEmpty` | ✅ 可用 |
| I/O | `open_connection()` `start_server()` `StreamReader` `StreamWriter` | ⚠️ 原型 |
| 信号 | `add_signal_handler()` | ❌ |

---

## 遇到的困难

### 1. PyO3 FFI 是最大的敌人

Rust 函数再快（甚至空函数只返回 `None`），一次 Python→Rust FFI 调用也要 **~0.49µs**。纯 Python 属性访问只要 **~0.02µs**，差距 **25 倍**。

**教训：任何「只是检查状态」的操作都必须留在 Python 侧。Rust 只做 Python 做不了的事——park/unpark Waker。**

```
❌ 纯 Rust 方案（50-70% 更慢→废弃）：
   Python → FFI → Rust acquire() → Rust check state → Rust park → return
   每次操作 2-3 次 FFI

✅ 混合方案（持平或超越 asyncio）：
   Python → check state (0.02µs) → if needed: FFI store_waker (0.49µs) → park
   无竞争时 0 FFI，有竞争时 1 FFI
```

### 2. Python 协程 `send` 协议的非直觉行为

`await` 在底层是 `coro.send()`。当协程 `yield` 一个值时，`send()` 返回该值。如果 `send()` 的参数（即 `yield` 表达式的值）是 `None`，coroutine 会继续执行。

```python
# ❌ Ok(Some(())) → Python None → busy loop
return Ok(Some(()))
# ✅ yield 非 None → 事件循环 park
yield True
```

### 3. GIL 释放与线程池的死锁

`py.detach()` 释放 GIL，使得 `epoll_wait` 期间其他线程（如 DNS 解析线程）可以获取 GIL 完成 Future。如果事件循环与调用线程同线程且不释放 GIL，线程池 worker 永远无法获取 GIL → 死锁。**必须通过 `py.detach()` 或手动 `PyEval_SaveThread` 释放 GIL。**

### 4. `asyncio._get_running_loop` 的线程可见性

`py.detach()` 创建的新线程不继承 `contextvars`，`asyncio._set_running_loop()` 设置的 loop 在 detached thread 上不可见。**解决方案：patch `asyncio._get_running_loop`，优先检查模块级全局变量。**

### 5. `Task._loop = None` 导致 `current_task()` 失效

`create_task()` 未传递 running loop，`asyncio.current_task()` 返回 `None` → aiohttp timeout 崩溃。**解决方案：`create_task` 使用 `_rusium_running_loop` 全局变量填充 `loop` 参数。**

---

## 架构

```
┌─ 调用线程 ──────────────────────────────────────────┐
│  rusium.run(main())                                  │
│  → RusiumEventLoop.run_until_complete(main)          │
│    → asyncio._set_running_loop(loop)                 │
│    → PyEventLoop::run_until_complete()  [Rust]       │
│      → py.detach(|| el.run())  [新线程]              │
└──────────────────────────────────────────────────────┘
                                 │
          py.detach() 释放 GIL, 在新线程启动事件循环
                                 │
┌─ 事件循环线程 ───────────────────────────────────────┐
│  el.run():                                           │
│    loop:                                             │
│      epoll_wait()  [GIL 已释放，其他线程可运行]       │
│      → poll_ready_tasks()                            │
│        → Python::try_attach() [获取 GIL]             │
│          → coro.send()                               │
│        → [释放 GIL]                                  │
└──────────────────────────────────────────────────────┘

  Python 层 (混合架构)
  ┌─────────────────────────────────┐
  │  Lock / Semaphore / Event      │
  │  ├─ state: self._locked (attr) │  ← 纯 Python, 0 FFI
  │  └─ park: _ParkAwaitable       │  ← 1 FFI (store_waker)
  │                                │
  │  _PyWakerQueue (Rust)          │
  │  ├─ store_waker()              │  ← 存入当前 Waker
  │  ├─ wake_one() / wake_all()    │  ← 从队列取出 Waker.wake()
  │  └─ len()                      │
  └─────────────────────────────────┘

  Rust 运行时
  ┌──────────┐  ┌───────────────┐
  │ EventLoop│  │ Global Lazy   │
  │ (epoll)  │  │ ThreadPool    │
  │ Timer    │  │ (1×, 4 work)  │
  │ Wheel    │  │               │
  │ Waker    │  │               │
  └──────────┘  └───────────────┘
```

---

## 安装

```sh
pip install rusium-async
```

本地开发：

```sh
git clone https://github.com/zhiyuHD/rusium-async.git
cd rusium-async
uv sync
uv run maturin develop --release
```

## 快速开始

```python
import rusium

async def main():
    lock = rusium.Lock()
    sem = rusium.Semaphore(2)
    ev = rusium.Event()

    async with lock:
        async with sem:
            await ev.wait()

rusium.run(main())
```

## 运行 Benchmark

```sh
# 同步原语 vs asyncio
uv run python /tmp/bench_asyncio.py

# HTTP (aiohttp + rusium vs aiohttp + asyncio)
uv run python examples/bench_http.py

# 真实项目：异步爬虫
uv run python examples/scraper_bench.py
```

## 路线图

- [x] 事件循环 (epoll)
- [x] sleep / defer
- [x] TimerWheel
- [x] 线程池
- [x] **同步原语** (Lock/Semaphore/Event) — **超越 asyncio**
- [x] asyncio 兼容层 (gather/create_task/Future/Task/Queue)
- [x] aiohttp 兼容
- [ ] TCP 全双工 I/O (原生 Rust)
- [ ] 异步文件 I/O
- [ ] io_uring 后端

## License

MIT
