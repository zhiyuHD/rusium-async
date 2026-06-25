"""
rusium — a high-performance Python async runtime engine written in Rust.
Native API + asyncio-compatible API.
"""

from ._rusium import (
    sleep as _raw_sleep,
    defer,
    _spawn,
    PyTaskHandle as TaskHandle,
    PySpawnedTask as SpawnedTask,
    PySpawnedTaskIter as SpawnedTaskIter,
    PyTcpStream as TcpStream,
    PyTcpListener as TcpListener,
    PyEventLoop as EventLoop,
)

from ._loop import RusiumEventLoop, RusiumLoopPolicy

from ._compat import (
    CancelledError,
    TimeoutError,
    InvalidStateError,
    Future,
    Task,
    current_task,
    all_tasks,
    ensure_future,
    create_task,
    gather,
    wait,
    wait_for,
    as_completed,
    shield,
    FIRST_COMPLETED,
    FIRST_EXCEPTION,
    ALL_COMPLETED,
    sleep,
    run,
    open_connection,
    start_server,
    StreamReader,
    StreamWriter,
    Lock,
    Semaphore,
    BoundedSemaphore,
    Event,
    Queue,
    QueueFull,
    QueueEmpty,
    timeout,
    TaskGroup,
    iscoroutine,
    iscoroutinefunction,
    isfuture,
    istask,
    get_event_loop,
)

__all__ = [
    "run", "sleep", "defer", "create_task", "gather",
    "wait", "wait_for", "as_completed", "shield",
    "Future", "Task", "TaskHandle",
    "current_task", "all_tasks", "ensure_future",
    "CancelledError", "TimeoutError", "InvalidStateError",
    "Lock", "Semaphore", "BoundedSemaphore", "Event", "Queue", "QueueFull", "QueueEmpty",
    "timeout", "TaskGroup",
    "open_connection", "start_server",
    "TcpStream", "TcpListener",
    "iscoroutine", "iscoroutinefunction",
    "isfuture", "istask",
    "FIRST_COMPLETED", "FIRST_EXCEPTION", "ALL_COMPLETED",
    "get_event_loop",
    "StreamReader", "StreamWriter",
    "_spawn", "SpawnedTask",
    "RusiumEventLoop", "RusiumLoopPolicy",
]
