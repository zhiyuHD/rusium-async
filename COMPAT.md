# asyncio 兼容层

`rusium._compat` 提供了与 `asyncio` 标准库 1:1 对应的 API，可以 **零成本迁移**——多数场景下只需改一行 import。

---

## 快速迁移

```python
# 改 import 即可
import rusium as asyncio

# 以下代码完全不用改
async def main():
    lock = asyncio.Lock()
    sem = asyncio.Semaphore(2)
    ev = asyncio.Event()
    ev.set()
    await ev.wait()

    async with lock:
        async with sem:
            pass

    task = asyncio.create_task(some_coro())
    await task

rusium.run(main())
```

或者只替换需要的部分：

```python
from rusium import run, gather, sleep, Lock, Semaphore, Event, Queue, Future, Task
```

---

## API 兼容表

### ✅ 稳定——完全兼容

| API | 说明 | 性能 vs asyncio |
|-----|------|----------------|
| `run(coro)` | 运行协程到完成 | **1.7x** |
| `sleep(secs)` | 异步休眠 | ≈ |
| `gather(*coros)` | 并发执行 | ≈ |
| `create_task(coro)` | 创建任务 | ≈ |
| `ensure_future(coro)` | 包装为 Task | ≈ |
| `Future` | 标准 Future | — |
| `Task` | 标准 Task | — |
| `current_task()` | 当前运行任务 | — |
| `Lock` | 互斥锁 | **1.1x** |
| `Semaphore` | 信号量 | **1.5x** |
| `BoundedSemaphore` | 有界信号量 | **1.5x** |
| `Event` | 事件 | **1.1x** |
| `Queue` / `QueueFull` / `QueueEmpty` | 队列 | — |
| `wait(tasks)` / `wait_for(fut, timeout)` | 等待 | — |
| `as_completed(tasks)` | 迭代完成的任务 | — |
| `shield(fut)` | 取消保护 | — |
| `CancelledError` / `TimeoutError` / `InvalidStateError` | 异常 | — |
| `iscoroutine` / `iscoroutinefunction` / `isfuture` / `istask` | 类型检查 | — |
| `timeout(delay)` | 超时上下文（不检查） | — |

### ⚠️ 可用但有限制

| API | 限制 |
|-----|------|
| `RusiumEventLoop` / `RusiumLoopPolicy` | 实现了 `AbstractEventLoop` 的部分接口，可配合 `asyncio.run()` 使用。TCP 传输层为 Python 实现（`_RawSocketTransport`），完整生产使用建议等原生 Rust TCP |
| `open_connection(host, port)` | 原型阶段，仅可用于测试 |
| `start_server(handler, host, port)` | 原型阶段 |
| `StreamReader` / `StreamWriter` | 配合 `open_connection` 使用 |

### ❌ 不支持

| API | 原因 |
|-----|------|
| `get_event_loop()` | Rusium 不维护全局 loop 引用，使用 `rusium.run()` 替代 |
| `set_event_loop()` / `new_event_loop()` | 同上 |
| `get_running_loop()` | 通过 `rusium._compat` 内部 patch 的 `asyncio._get_running_loop` 实现，不直接暴露 |
| `loop.run_forever()` / `loop.stop()` | 事件循环生命周期由 `run()` 管理 |
| `add_signal_handler()` | 未实现信号处理 |
| `subprocess_shell()` / `subprocess_exec()` | 未实现子进程 |
| `connect_read_pipe()` / `connect_write_pipe()` | 未实现管道 |
| `create_unix_connection()` / `create_unix_server()` | 未实现 Unix socket |

---

## 第三方库兼容

### aiohttp ✅ 可用

```
rusium + aiohttp:   83.4±3.5ms   2,397 req/s
asyncio + aiohttp:  82.3±5.5ms   2,430 req/s
Speed: 0.99x  (-1%)   ← 统计误差内持平
```

```python
import rusium
import aiohttp

async def main():
    async with aiohttp.ClientSession() as session:
        async with session.get('https://example.com') as resp:
            print(await resp.text())

rusium.run(main())
```

### 其他依赖 asyncio 的库

**理论上可用**（只要只使用了上表中 ✅ 的 API）：

- `aiofiles`
- `aiosqlite`
- `aioinflux`
- `aiohttp` ✅ 已验证

**可能不可用**（使用了 ❌ 的 API，如 `get_event_loop()`）：

- `asyncpg`（使用 `get_event_loop()`）
- `uvicorn`（使用 `get_event_loop()` + `loop.create_server()`）
- `asyncio.run()` 驱动的框架需要设置 `RusiumLoopPolicy`

```python
import rusium
from rusium._loop import RusiumLoopPolicy
import asyncio
asyncio.set_event_loop_policy(RusiumLoopPolicy())

# 现在 asyncio.run() 也会使用 Rusium 的事件循环
asyncio.run(...)
```

---

## 架构说明

```
┌─ 调用线程 ──────────────────────────────────────────┐
│  rusium.run(main())                                  │
│  → RusiumEventLoop.run_until_complete(main)          │
│    → asyncio._set_running_loop(loop)                 │
│    → _rusium_running_loop = loop  (全局覆盖)          │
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
│            → asyncio._get_running_loop() → 返回 loop │
│              (通过全局 _rusium_running_loop 找到)     │
│        → Python::try_attach() 返回 [释放 GIL]        │
└──────────────────────────────────────────────────────┘
```

关键点：

1. **事件循环在 detached thread 上运行**——`py.detach()` 创建新线程并释放 GIL。这保证 `epoll_wait` 期间 GIL 空闲，线程池（DNS 解析等）可以正常获取 GIL。

2. **Running loop 通过全局变量可见**——`asyncio._get_running_loop()` 在 `rusium._compat` 中被 patch，优先检查全局 `_rusium_running_loop`。由于 `py.detach()` 创建的新线程没有继承 `contextvars`，标准 `asyncio._set_running_loop()` 在 detached thread 上不可见。patch 解决了这个问题。

3. **同步原语：混合 Python/Rust**——`Lock`、`Semaphore`、`Event` 的状态在纯 Python 属性中（`self._locked`、`self._value`、`self._set`），仅 park 操作通过 Rust `PyWakerQueue` 实现。无竞争时 0 FFI，有竞争时 1 FFI/次。

4. **Generator-based `__await__`**——每个 park 操作 1 次 FFI 调用（`store_waker()`），通过 `_ParkAwaitable` class 的 `__await__` 方法 + `yield True` 实现。Python 3.14 兼容。

---

## 基准测试

```sh
# 同步原语
uv run python -m pytest bench/

# HTTP (aiohttp)
uv run python examples/bench_http.py
uv run python examples/bench_http.py --quick
```

完整数据见 [README.md#同步原语-vs-标准库-asyncio](README.md)。
