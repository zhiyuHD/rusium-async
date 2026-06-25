"""
rusium._compat — drop-in asyncio compatibility layer.

Usage:
    import rusium as asyncio
    # or
    from rusium._compat import run, sleep, gather, create_task, Task, ...
"""

import inspect
import contextlib
import time as _time

from ._rusium import _spawn as _rusium_spawn
from ._rusium import run as _rusium_run
from ._rusium import sleep as _rusium_raw_sleep
from ._rusium import PyWakerQueue as _PyWakerQueue
from ._rusium import PyEventLoop as _PyEventLoop

import asyncio
import asyncio.tasks as _asyncio_tasks

# ─── Running loop compatibility for aiohttp ────────────
# The event loop runs on a detached thread (py.detach), so the standard
# thread-local registered loop is invisible.  We patch asyncio._get_running_loop
# to check a module-level global first.

_rusium_running_loop = None

def _patch_running_loop():
    original_get = asyncio._get_running_loop
    def patched_get():
        loop = _rusium_running_loop
        if loop is not None:
            return loop
        return original_get()
    asyncio._get_running_loop = patched_get

_patch_running_loop()

# ─── Exceptions ───────────────────────────────────────────────

class CancelledError(BaseException):
    """Task was cancelled."""

class TimeoutError(Exception):
    """Operation timed out."""

class InvalidStateError(Exception):
    """Invalid future/task state."""

# ─── Future ───────────────────────────────────────────────────

_FUTURE_STATES = ("PENDING", "CANCELLED", "FINISHED")

class Future:
    """A future that can be awaited. Not thread-safe."""

    def __init__(self, *, loop=None):
        self._state = "PENDING"
        self._result = None
        self._exception = None
        self._callbacks = []
        self._asyncio_future_blocking = False
        self._loop = loop

    def __await__(self):
        if not self.done():
            self._asyncio_future_blocking = True
            yield self
        if not self.done():
            raise InvalidStateError("Future not done after yield")
        return self.result()

    def result(self):
        if self._state == "CANCELLED":
            raise CancelledError()
        if self._state != "FINISHED":
            raise InvalidStateError("Future not done")
        if self._exception:
            raise self._exception
        return self._result

    def exception(self):
        if self._state == "CANCELLED":
            raise CancelledError()
        if self._state != "FINISHED":
            raise InvalidStateError("Future not done")
        return self._exception

    def done(self):
        return self._state != "PENDING"

    def cancelled(self):
        return self._state == "CANCELLED"

    def add_done_callback(self, fn, *, context=None):
        if self.done():
            fn(self)
        else:
            self._callbacks.append(fn)

    def remove_done_callback(self, fn):
        try:
            self._callbacks.remove(fn)
            return True
        except ValueError:
            return False

    def cancel(self, msg=None):
        if self._state != "PENDING":
            return False
        self._state = "CANCELLED"
        self._schedule_callbacks()
        return True

    def set_result(self, result):
        if self._state != "PENDING":
            raise InvalidStateError(f"Future state is {self._state}")
        self._result = result
        self._state = "FINISHED"
        self._schedule_callbacks()

    def set_exception(self, exception):
        if self._state != "PENDING":
            raise InvalidStateError(f"Future state is {self._state}")
        self._exception = exception
        self._state = "FINISHED"
        self._schedule_callbacks()

    def _schedule_callbacks(self):
        for cb in self._callbacks:
            cb(self)
        self._callbacks.clear()

    def __repr__(self):
        s = f"<{type(self).__name__} {self._state.lower()}"
        if self._state == "FINISHED":
            if self._exception:
                s += f" exception={self._exception!r}"
            else:
                s += f" result={self._result!r}"
        s += ">"
        return s

# ─── Task ─────────────────────────────────────────────────────

_current_task = [None]

def current_task(loop=None):
    """Return the currently running Task, or None."""
    return _current_task[0]

def all_tasks(loop=None):
    """Return a set of all tasks. (Stub — not tracked globally yet.)"""
    return set()

class Task(Future):
    """A Future wrapping a coroutine, scheduled on the event loop."""

    def __init__(self, coro, *, loop=None, name=None, context=None):
        super().__init__(loop=loop)
        self._coro = coro
        self._name = name
        self._context = context
        self._must_cancel = False
        self._fut_waiter = None
        self._spawned = None
        self._cancel_waker = None  # set by Rust SpawnedFuture during poll
        self._log_destroy_pending = False
        self._ensure_spawned()

    async def _run(self):
        try:
            result = await self._coro
            if not self.cancelled():
                self.set_result(result)
        except CancelledError:
            self._state = "CANCELLED"
        except Exception as e:
            if not self.cancelled():
                self.set_exception(e)

    def _ensure_spawned(self):
        if self._spawned is None:
            self._spawned = _rusium_spawn(self._run(), task=self)

    def __await__(self):
        self._ensure_spawned()
        yield from self._spawned.__await__()
        return self.result()

    def get_name(self):
        return self._name

    def set_name(self, value):
        self._name = value

    def cancel(self, msg=None):
        if self._state != "PENDING":
            return False
        self._must_cancel = True
        if self._cancel_waker is not None:
            self._cancel_waker(self)
        return True

    def cancelling(self):
        return 0

    def uncancel(self):
        return 0

def create_task(coro, *, name=None, context=None, loop=None):
    """Schedule a coroutine and return a Task."""
    if loop is None:
        loop = _rusium_running_loop
    return Task(coro, loop=loop, name=name, context=context)

def ensure_future(coro_or_future, *, loop=None):
    """Wrap coroutine in a Task if not already a Future/Task."""
    if isinstance(coro_or_future, Future):
        return coro_or_future
    return create_task(coro_or_future, loop=loop)

# ─── sleep (alias) ────────────────────────────────────────────

async def sleep(delay, result=None):
    """Sleep delay seconds, optionally returning a result."""
    await _rusium_raw_sleep(delay)
    return result

# ─── run ──────────────────────────────────────────────────────

_run_loop = None

def run(main, *, debug=None, loop_factory=None):
    """Execute a coroutine and return its result."""
    global _run_loop, _rusium_running_loop
    if _run_loop is None or _run_loop.is_closed():
        _run_loop = _PyEventLoop()
    from ._loop import RusiumEventLoop
    loop = RusiumEventLoop(_loop=_run_loop)
    _rusium_running_loop = loop
    try:
        return loop.run_until_complete(main)
    finally:
        _rusium_running_loop = None

# ─── gather ───────────────────────────────────────────────────

async def _gather_one(fut):
    """Await a single future/coroutine, return result or exception."""
    try:
        return await fut
    except BaseException as e:
        return e  # wrapped in _gather_future

async def _gather_one_or_raise(fut):
    """Await a single future/coroutine, raise immediately on error."""
    return await fut

class _GatherFuture(Future):
    """Future returned by gather()."""
    pass

async def gather(*coros_or_futures, return_exceptions=False):
    """Run awaitables concurrently and return results in order.

    If return_exceptions is False (default), the first exception
    propagates immediately. If True, exceptions are returned as values.
    """
    if not coros_or_futures:
        return []

    tasks = [create_task(c) if not isinstance(c, Future) else c
             for c in coros_or_futures]

    if return_exceptions:
        results = []
        for t in tasks:
            r = await _gather_one(t)
            results.append(r)
        return results
    else:
        return [await t for t in tasks]

# ─── wait / wait_for / as_completed ───────────────────────────

FIRST_COMPLETED = "FIRST_COMPLETED"
FIRST_EXCEPTION = "FIRST_EXCEPTION"
ALL_COMPLETED = "ALL_COMPLETED"

async def wait(tasks, *, timeout=None, return_when=ALL_COMPLETED):
    """Wait for tasks to complete. Returns (done, pending)."""
    # Simple implementation: wait for all tasks
    done = set()
    pending = set(tasks)
    t0 = None
    for t in tasks:
        if timeout is not None:
            if t0 is None:
                t0 = _time.time()
            remaining = timeout - (_time.time() - t0)
            if remaining <= 0:
                break
            await _rusium_raw_sleep(0)  # yield
        try:
            await t
            done.add(t)
            pending.discard(t)
            if return_when == FIRST_COMPLETED:
                break
        except BaseException:
            done.add(t)
            pending.discard(t)
            if return_when == FIRST_EXCEPTION:
                break
    return done, pending

async def wait_for(fut, timeout):
    """Wait for a future/coroutine with a timeout."""
    import time as _time
    t0 = _time.monotonic()
    async def _wrapped():
        try:
            return await fut
        except BaseException as e:
            return _Raise(e)

    class _Raise:
        __slots__ = ('exc',)
        def __init__(self, exc):
            self.exc = exc

    async def _with_timeout():
        await _rusium_raw_sleep(timeout)
        return _TimeoutSentinel()

    class _TimeoutSentinel:
        pass

    # Race between the actual future and the timeout
    result = await _gather_two(_wrapped(), _with_timeout())
    if isinstance(result, _TimeoutSentinel):
        raise TimeoutError()
    if isinstance(result, _Raise):
        raise result.exc
    return result

async def _gather_two(a, b):
    """Gather two awaitables. Return whichever finishes first."""
    # Since we don't have Task.race(), we poll them sequentially
    # by creating tasks and awaiting both
    ta = create_task(a)
    tb = create_task(b)
    done, _ = await wait([ta, tb], return_when=FIRST_COMPLETED)
    # Cancel the slower one
    for t in (ta, tb):
        if t not in done:
            t.cancel()
    # Return result of the finished one
    result = await list(done)[0]
    return result

def as_completed(tasks, *, timeout=None):
    """Return iterator that yields results as tasks complete (stub)."""
    # Simplified: just yield results in order
    class _AsCompleted:
        def __init__(self, tasks):
            self._tasks = list(tasks)
            self._it = iter(self._tasks)
        def __aiter__(self):
            return self
        async def __anext__(self):
            t = next(self._it)
            return await t
    return _AsCompleted(tasks)

# ─── I/O stubs ────────────────────────────────────────────────

async def open_connection(host, port, *,
                          loop=None, limit=None, **kw):
    """Open a TCP connection."""
    from ._rusium import open_connection as _native_open
    raw = _native_open(host, port)
    return _wrap_stream(raw)

async def start_server(client_callback, host, port, *,
                       loop=None, **kw):
    """Start a TCP server. (Prototype — basic stub.)"""
    from ._rusium import start_server as _native_start
    return _native_start(client_callback, host, port)

def _wrap_stream(raw):
    """Wrap a rusium PyTcpStream into (StreamReader, StreamWriter)."""
    return StreamReader(raw), StreamWriter(raw)

class StreamReader:
    """asyncio-compat StreamReader backed by rusium PyTcpStream."""
    def __init__(self, stream=None):
        self._stream = stream
        self._buffer = b""

    async def read(self, n=-1):
        if self._buffer:
            if n < 0:
                data = self._buffer
                self._buffer = b""
            else:
                data = self._buffer[:n]
                self._buffer = self._buffer[n:]
            if n >= 0 and len(data) == n:
                return data
            n = n - len(data) if n > 0 else -1
        else:
            data = b""
        while self._stream is not None:
            chunk = await self._stream.read(n if n > 0 else 65536)
            if not chunk:
                break
            data += chunk
            if n > 0 and len(data) >= n:
                self._buffer = data[n:]
                data = data[:n]
                break
        return data

    async def readline(self):
        idx = self._buffer.find(b"\n")
        if idx >= 0:
            line = self._buffer[:idx+1]
            self._buffer = self._buffer[idx+1:]
            return line
        data = self._buffer
        self._buffer = b""
        while self._stream is not None:
            chunk = await self._stream.read(1)
            if not chunk:
                break
            data += chunk
            if chunk == b"\n":
                break
        return data

    async def readexactly(self, n):
        data = await self.read(n)
        if len(data) < n:
            raise Exception("not enough data")
        return data

    async def readuntil(self, separator=b"\n"):
        data = b""
        while True:
            chunk = await self.read(1)
            if not chunk:
                break
            data += chunk
            if data.endswith(separator):
                break
        return data

    def at_eof(self):
        return False

class StreamWriter:
    """asyncio-compat StreamWriter backed by rusium PyTcpStream."""
    def __init__(self, stream=None):
        self._stream = stream
        self._pending = None

    def write(self, data):
        self._pending = data

    def writelines(self, lines):
        self._pending = b"".join(lines)

    async def drain(self):
        if self._pending is not None and self._stream is not None:
            await self._stream.write(self._pending)
            self._pending = None

    def close(self):
        if self._stream is not None:
            self._stream.close()
            self._stream = None

    async def wait_closed(self):
        pass

# ─── Locks ────────────────────────────────────────────────────

# ─── Generator-based park helper ──────────────────────────
# Using a generator for __await__ means 1 FFI call per park
# (store_waker) instead of 2 (__await__ + __next__ iterator).

class _ParkAwaitable:
    """Awaitable that stores the current waker and parks the task."""
    __slots__ = ('_park',)

    def __init__(self, park):
        self._park = park

    def __await__(self):
        self._park.store_waker()
        yield True

class Lock:
    """Simplified asyncio-compat Lock — hybrid Python/Rust."""
    def __init__(self):
        self._locked = False
        self._waiters = 0
        self._park = _PyWakerQueue()

    async def acquire(self):
        while self._locked:
            self._waiters += 1
            await _ParkAwaitable(self._park)
            self._waiters -= 1
        self._locked = True
        return True

    def release(self):
        if not self._locked:
            raise RuntimeError("Lock not acquired")
        self._locked = False
        if self._waiters:
            self._park.wake_one()

    def locked(self):
        return self._locked

    async def __aenter__(self):
        await self.acquire()
        return self

    async def __aexit__(self, *args):
        self.release()

class Semaphore:
    """Simplified asyncio-compat Semaphore — hybrid Python/Rust."""
    def __init__(self, value=1):
        self._value = value
        self._waiters = 0
        self._park = _PyWakerQueue()

    async def acquire(self):
        while self._value <= 0:
            self._waiters += 1
            await _ParkAwaitable(self._park)
            self._waiters -= 1
        self._value -= 1
        return True

    def release(self):
        self._value += 1
        if self._waiters:
            self._park.wake_one()

    def locked(self):
        return self._value <= 0

    async def __aenter__(self):
        await self.acquire()
        return self

    async def __aexit__(self, *args):
        self.release()

class BoundedSemaphore:
    """Simplified asyncio-compat BoundedSemaphore — hybrid Python/Rust."""
    def __init__(self, value=1):
        self._bound = value
        self._value = value
        self._waiters = 0
        self._park = _PyWakerQueue()

    async def acquire(self):
        while self._value <= 0:
            self._waiters += 1
            await _ParkAwaitable(self._park)
            self._waiters -= 1
        self._value -= 1
        return True

    def release(self):
        if self._value >= self._bound:
            raise ValueError("Semaphore released too many times")
        self._value += 1
        if self._waiters:
            self._park.wake_one()

    def locked(self):
        return self._value <= 0

    async def __aenter__(self):
        await self.acquire()
        return self

    async def __aexit__(self, *args):
        self.release()

class Event:
    """Simplified asyncio-compat Event — hybrid Python/Rust."""
    def __init__(self):
        self._set = False
        self._waiters = 0
        self._park = _PyWakerQueue()

    def set(self):
        self._set = True
        if self._waiters:
            self._park.wake_all()

    def clear(self):
        self._set = False

    def is_set(self):
        return self._set

    async def wait(self):
        if self._set:
            return True
        while not self._set:
            self._waiters += 1
            await _ParkAwaitable(self._park)
            self._waiters -= 1
        return True

# ─── Queue ────────────────────────────────────────────────────

class Queue:
    """Simplified asyncio-compat Queue."""

    def __init__(self, maxsize=0):
        self._maxsize = maxsize
        self._items = []
        self._getters = []
        self._putters = []

    def qsize(self):
        return len(self._items)

    def empty(self):
        return not self._items

    def full(self):
        return self._maxsize > 0 and len(self._items) >= self._maxsize

    async def put(self, item):
        while self.full():
            fut = Future()
            self._putters.append(fut)
            await fut
        self._items.append(item)
        if self._getters:
            self._getters.pop(0).set_result(self)

    def put_nowait(self, item):
        if self.full():
            raise QueueFull
        self._items.append(item)
        if self._getters:
            self._getters.pop(0).set_result(self)

    async def get(self):
        while not self._items:
            fut = Future()
            self._getters.append(fut)
            await fut
        item = self._items.pop(0)
        if self._putters:
            self._putters.pop(0).set_result(self)
        return item

    def get_nowait(self):
        if not self._items:
            raise QueueEmpty
        return self._items.pop(0)

class QueueFull(Exception):
    pass

class QueueEmpty(Exception):
    pass

# ─── timeout context manager ──────────────────────────────────

class timeout:
    """Async context manager that raises TimeoutError if the body takes too long."""

    def __init__(self, delay):
        self._delay = delay
        self._task = None
        self._timer_task = None

    async def __aenter__(self):
        self._task = current_task()
        if self._task is None:
            raise RuntimeError(
                "Timeout context manager should be used inside a task"
            )
        self._timer_task = create_task(self._run_timer())
        return self

    async def _run_timer(self):
        try:
            await sleep(self._delay)
            self._task.cancel()
        except CancelledError:
            pass

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self._timer_task is not None:
            self._timer_task.cancel()
            try:
                await self._timer_task
            except (CancelledError, StopIteration):
                pass
        if exc_type is CancelledError:
            raise TimeoutError from exc_val
        return False

# ─── TaskGroup ────────────────────────────────────────────

class TaskGroup:
    """Structured concurrency: tasks are cancelled on group exit."""

    def __init__(self):
        self._tasks = []

    def create_task(self, coro, *, name=None, context=None):
        task = create_task(coro, name=name, context=context)
        self._tasks.append(task)
        return task

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if exc_type is not None:
            for t in self._tasks:
                if not t.done():
                    t.cancel()
            await gather(*self._tasks, return_exceptions=True)
            return False

        results = await gather(*self._tasks, return_exceptions=True)
        errors = [
            r for r in results
            if isinstance(r, BaseException) and not isinstance(r, CancelledError)
        ]
        if errors:
            if len(errors) == 1:
                raise errors[0]
            raise ExceptionGroup("TaskGroup failed", errors)
        return False

# ─── Helpers ──────────────────────────────────────────────────

def iscoroutine(obj):
    return inspect.iscoroutine(obj)

def iscoroutinefunction(func):
    return inspect.iscoroutinefunction(func)

def isfuture(obj):
    return isinstance(obj, Future)

def istask(obj):
    return isinstance(obj, Task)

# ─── Event loop stubs ─────────────────────────────────────────

def get_event_loop():
    """Return the running event loop, or raise."""
    try:
        return asyncio.get_running_loop()
    except RuntimeError:
        raise RuntimeError(
            "Rusium does not support get_event_loop() without a running loop. "
            "Use rusium.run() instead."
        )

def set_event_loop(loop):
    raise NotImplementedError

def new_event_loop():
    raise NotImplementedError

# ─── Shield ───────────────────────────────────────────────────

async def shield(fut, *, loop=None):
    """Protect an awaitable from cancellation."""
    # Simplified: just pass through
    return await fut

# ─── Running loop stubs ───────────────────────────────────────

def get_running_loop():
    return None

class AbstractEventLoop:
    pass

# ─── __all__ ──────────────────────────────────────────────────

__all__ = [
    "run", "sleep", "gather", "wait", "wait_for", "as_completed",
    "create_task", "ensure_future", "shield",
    "Future", "Task", "current_task", "all_tasks",
    "CancelledError", "TimeoutError", "InvalidStateError",
    "iscoroutine", "iscoroutinefunction", "isfuture", "istask",
    "FIRST_COMPLETED", "FIRST_EXCEPTION", "ALL_COMPLETED",
    "open_connection", "start_server",
    "StreamReader", "StreamWriter",
    "Lock", "Semaphore", "BoundedSemaphore", "Event", "Queue", "QueueFull", "QueueEmpty",
    "get_event_loop", "set_event_loop", "new_event_loop",
    "timeout", "TaskGroup",
]
