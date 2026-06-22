# RusiumAsync

[![PyPI](https://img.shields.io/pypi/v/rusium-async)](https://pypi.org/project/rusium-async/)
[![Python](https://img.shields.io/pypi/pyversions/rusium-async)](https://pypi.org/project/rusium-async/)
[![License](https://img.shields.io/github/license/zhiyuHD/rusium-async)](LICENSE)

**RusiumAsync** 是一个用 Rust 编写的高性能 Python 异步运行时引擎。它提供了原生的异步 I/O 原语和兼容 asyncio 的 API。

_RusiumAsync is a high-performance Python async runtime engine written in Rust, featuring native async primitives and asyncio-compatible APIs._

---

## 特性 / Features

- ⚡ **纯 Rust 事件循环** — 基于 epoll + eventfd 的 IO 多路复用，零 Python 开销
- 🕒 **精确计时器** — TimerWheel（二叉堆）实现，`sleep()` 精度可达 ~1ms
- 🧵 **线程池** — `defer()` 将 CPU 密集型任务卸载到后台线程
- 🔔 **回调支持** — deferred 任务完成时可执行 Python 回调
- 🔄 **双 API** — 原生 `rusium.*` API + `rusium._compat` asyncio 兼容层
- 📦 **pip 可安装** — 纯二进制 wheel，无需编译工具链

---

## 安装 / Installation

```sh
pip install rusium-async
```

本地开发：

```sh
git clone https://github.com/zhiyuHD/rusium-async.git
cd rusium-async
uv run maturin develop --release
```

---

## 快速开始 / Quick Start

### 基础用法

```python
import rusium
import time

async def main():
    # 异步睡眠 — 精准，不阻塞事件循环
    t0 = time.monotonic()
    await rusium.sleep(0.5)
    print(f"睡了 {time.monotonic() - t0:.2f}s")

rusium.run(main())
```

### CPU 密集型任务

```python
import rusium

def fibonacci(n):
    a, b = 0, 1
    for _ in range(n):
        a, b = b, a + b
    return a

async def main():
    # 在后台线程池执行，不阻塞事件循环
    result = await rusium.defer(fibonacci, 5000)
    print(f"fib(5000) = {result}")

    # 带回调
    results = []
    for i in range(5):
        await rusium.defer(fibonacci, 100 * i,
                           callback=lambda v: results.append(v))
    print(results)

rusium.run(main())
```

### 混合负载

```python
import rusium

async def main():
    # sleep + defer 组合
    await rusium.sleep(0.1)
    result = await rusium.defer(lambda: 42)
    print(result)  # 42

rusium.run(main())
```

---

## API 参考 / API Reference

| 函数 | 参数 | 返回值 | 说明 |
|---|---|---|---|
| `rusium.run(coro)` | 协程对象 | 协程返回值 | 运行协程到完成 |
| `rusium.sleep(secs)` | `float` | `None` | 异步睡眠 secs 秒 |
| `rusium.defer(func, *args, callback=None)` | `callable`, `*args`, `callback` | `TaskHandle` | 线程池执行，返回 awaitable handle |
| `TaskHandle.cancel()` | — | — | 取消任务（标记式） |
| `rusium.open_connection(host, port)` | `str`, `int` | `reader, writer` | ⚠️ 原型阶段 |
| `rusium.start_server(handler, host, port)` | `callable`, `str`, `int` | `TcpListener` | ⚠️ 原型阶段 |

### asyncio 兼容层

```python
from rusium._compat import run

async def main():
    await rusium.sleep(0.5)

run(main())  # 类似 asyncio.run()
```

---

## 性能 / Benchmarks

```
sleep(0)       ×2.0K   均值  0.000ms
sleep(0.001)   ×200    均值  1.07ms    (+70µs 调度开销)
sleep(0.01)    ×200    均值  10.2ms    (±2%)
sleep(0.1)     ×50     均值  100.2ms   (±0.2%)

sleep(0) 吞吐:  ~3.0M ops/s
defer(noop) 吞吐:  ~45K  ops/s
defer(fib5000) 耗时: ~0.3ms/次
```

运行压测：

```sh
# 完整
uv run python examples/benchmark.py
# 快速
uv run python examples/benchmark.py --quick
```

---

## 架构 / Architecture

```
┌─────────────────────────────────────┐
│  Python 层                          │
│  rusium.run / sleep / defer / ...  │
│  (PyO3 #[pyfunction] / #[pyclass])  │
├─────────────────────────────────────┤
│  Rust 运行时                         │
│  ┌─────────┐  ┌────────┐           │
│  │ EventLoop│  │ Thread │           │
│  │ (epoll)  │  │  Pool  │           │
│  │ Timer    │  │ (mpsc) │           │
│  │ Wheel    │  │        │           │
│  │ Waker    │  │        │           │
│  └─────────┘  └────────┘           │
│  ┌────────────────────────────┐     │
│  │   runtime::RuntimeContext   │     │
│  │   (thread_local)            │     │
│  └────────────────────────────┘     │
├─────────────────────────────────────┤
│  Rust 层                            │
│  task (waker / scheduler)          │
│  io (TcpStream / TcpListener)      │
└─────────────────────────────────────┘
```

### 关键设计 / Key Design

- **事件循环**: epoll ET（边缘触发）+ eventfd 唤醒，单线程
- **计时器**: 二叉堆 (`BinaryHeap<TimerEntry>`)，Waker 到期触发
- **任务**: 自定义 `RawWaker` + `Waker`，每个任务独立唤醒
- **线程池**: `crossbeam` channel 分发，worker 通过 GIL 安全执行 Python
- **GIL 管理**: 每次 poll 时通过 `Python::attach` 临时获取 GIL，epoll 等待期间释放

---

## 开发 / Development

```sh
# 依赖
pip install uv
uv sync

# 构建（release）
uv run maturin develop --release

# 运行压测
uv run python examples/benchmark.py --quick

# 运行完整测试
uv run python examples/benchmark.py
```

### 目录结构 / Project Structure

```
rusium-async/
├── rusium/              # Python 包
│   ├── __init__.py      # 导出 public API
│   └── _compat.py       # asyncio 兼容层
├── src/                 # Rust 源码
│   ├── lib.rs           # PyO3 入口
│   ├── runtime/         # 事件循环 / 计时器 / waker
│   │   ├── loop_.rs     # EventLoop (epoll)
│   │   ├── timer.rs     # TimerWheel
│   │   ├── waker.rs     # RawWaker
│   │   ├── task.rs      # Task 包装
│   │   └── mod.rs       # RuntimeContext (thread_local)
│   ├── task/            # 线程池
│   │   ├── pool.rs      # ThreadPool
│   │   ├── scheduler.rs # TaskScheduler
│   │   └── handle.rs    # TaskHandle
│   ├── python/          # Python bindings
│   │   ├── run.rs       # rusium.run()
│   │   ├── sleep.rs     # rusium.sleep()
│   │   ├── defer.rs     # rusium.defer()
│   │   └── tcp.rs       # TCP 原型
│   └── io/              # I/O 抽象
├── examples/
│   └── benchmark.py     # 性能压测
└── pyproject.toml       # 构建配置
```

---

## 路线图 / Roadmap

### Phase 1 ✅
- [x] 基础事件循环 (epoll)
- [x] sleep / defer / run
- [x] TimerWheel 计时器
- [x] 线程池 + awaitable handle
- [x] 发布到 PyPI

### Phase 2 🚧
- [ ] TCP 全双工 I/O
- [ ] `rusium.gather()` / `rusium.create_task()`
- [ ] 异步文件 I/O
- [ ] Signal 处理

### Phase 3 🔭
- [ ] io_uring 后端
- [ ] 多线程事件循环
- [ ] asyncio 全覆盖兼容

---

## License

MIT
