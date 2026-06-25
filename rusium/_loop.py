"""
rusium._loop — RusiumEventLoop, a drop-in asyncio.AbstractEventLoop
 backed by rusium's Rust event loop.
"""

import asyncio
import contextvars
import threading
import time
import socket as _socket
import sys
import functools
import errno as _errno

from ._rusium import PyEventLoop as _RustLoop
from ._rusium import open_connection as _rusium_open_connection
from ._compat import Future as RusiumFuture, Task as RusiumTask, CancelledError

__all__ = ["RusiumEventLoop", "RusiumLoopPolicy"]


class _RusiumHandle:
    __slots__ = ("_callback", "_args", "_loop", "_cancelled", "_context")

    def __init__(self, callback, args, loop, *, context=None):
        self._callback = callback
        self._args = args
        self._loop = loop
        self._cancelled = False
        self._context = context

    def cancel(self):
        self._cancelled = True

    def cancelled(self):
        return self._cancelled


class _RusiumTimerHandle(_RusiumHandle):
    __slots__ = ("_when",)

    def __init__(self, when, callback, args, loop, *, context=None):
        super().__init__(callback, args, loop, context=context)
        self._when = when

    def when(self):
        return self._when


class _RawSocketTransport:
    """asyncio.Transport backed by a raw Python socket and event loop fd monitoring."""

    def __init__(self, loop, protocol, sock, extra=None):
        self._loop = loop
        self._protocol = protocol
        self._sock = sock
        self._extra = extra or {}
        self._closing = False
        self._write_buffer = bytearray()
        self._fd = sock.fileno()

        sock.setblocking(False)
        self._loop.add_reader(self._fd, self._on_read)
        protocol.connection_made(self)

    # ── Read ──────────────────────────────────────────────

    def _on_read(self):
        if self._closing:
            return
        try:
            data = self._sock.recv(65536)
        except BlockingIOError:
            return
        except ConnectionResetError:
            self._on_conn_lost(None)
            return
        except OSError as e:
            self._on_conn_lost(e)
            return

        if not data:
            self._on_eof()
            return

        try:
            self._protocol.data_received(data)
        except Exception:
            self._on_conn_lost(None)

    def _on_write(self):
        if self._closing:
            return
        if not self._write_buffer:
            self._loop.remove_writer(self._fd)
            return
        try:
            n = self._sock.send(bytes(self._write_buffer))
            self._write_buffer = self._write_buffer[n:]
        except BlockingIOError:
            return
        except OSError as e:
            self._on_conn_lost(e)
            return

        if not self._write_buffer:
            self._loop.remove_writer(self._fd)

    def _on_eof(self):
        if self._closing:
            return
        eof_cb = getattr(self._protocol, 'eof_received', None)
        if eof_cb is not None:
            try:
                keep_open = eof_cb()
            except Exception:
                keep_open = False
            if keep_open:
                return
        self._on_conn_lost(None)

    def _on_conn_lost(self, exc):
        if self._closing:
            return
        self._closing = True
        try:
            self._loop.remove_reader(self._fd)
        except Exception:
            pass
        try:
            self._loop.remove_writer(self._fd)
        except Exception:
            pass
        try:
            self._sock.close()
        except Exception:
            pass
        cb = getattr(self._protocol, 'connection_lost', None)
        if cb is not None:
            try:
                cb(exc)
            except Exception:
                pass

    # ── Write ─────────────────────────────────────────────

    def write(self, data):
        if self._closing:
            return
        if isinstance(data, memoryview):
            data = bytes(data)
        elif not isinstance(data, bytes):
            data = bytes(data)
        if not self._write_buffer:
            try:
                n = self._sock.send(data)
                if n < len(data):
                    self._write_buffer += data[n:]
                    self._flush_write()
                return
            except BlockingIOError:
                pass
            except OSError as e:
                self._on_conn_lost(e)
                return
        self._write_buffer += data
        self._flush_write()

    def _flush_write(self):
        if self._write_buffer:
            self._loop.add_writer(self._fd, self._on_write)

    def writelines(self, lines):
        for chunk in lines:
            self.write(chunk)

    async def drain(self):
        while self._write_buffer and not self._closing:
            from ._compat import sleep as _a_sleep
            await _a_sleep(0)
        if self._closing:
            raise ConnectionError("Connection closed")

    def close(self):
        self._on_conn_lost(None)

    def abort(self):
        self._on_conn_lost(None)

    def is_closing(self):
        return self._closing

    def get_extra_info(self, name, default=None):
        if name == 'socket':
            return self._sock
        if name == 'sockname':
            try:
                return self._sock.getsockname()
            except OSError:
                return default
        if name == 'peername':
            try:
                return self._sock.getpeername()
            except OSError:
                return default
        if name == 'sslcontext':
            return None
        if name == 'ssl_object':
            return None
        return self._extra.get(name, default)

    def set_protocol(self, protocol):
        self._protocol = protocol

    def get_protocol(self):
        return self._protocol


class _SslTransport(_RawSocketTransport):
    """Transport over an SSL-wrapped socket."""

    def __init__(self, loop, protocol, sock, ssl_context, *, server_hostname=None, extra=None):
        self._raw_sock = sock
        self._ssl_context = ssl_context
        self._ssl_sock = ssl_context.wrap_socket(
            sock, server_side=False, do_handshake_on_connect=False,
            server_hostname=server_hostname,
        )
        self._ssl_sock.setblocking(False)
        self._handshake_done = False
        # Skip RawSocketTransport.__init__ — we call connection_made after handshake
        self._loop = loop
        self._protocol = protocol
        self._extra = extra or {}
        self._closing = False
        self._write_buffer = bytearray()
        # wrap_socket dup's the fd, so use ssl_sock.fileno()
        self._fd = self._ssl_sock.fileno()

    async def do_handshake(self):
        """Perform SSL handshake, then register reader and notify protocol."""
        import ssl as _ssl_mod
        while True:
            try:
                self._ssl_sock.do_handshake()
                break
            except _ssl_mod.SSLWantReadError:
                fut = self._loop.create_future()
                self._loop.add_reader(self._fd, _set_future(fut))
                try:
                    await fut
                finally:
                    self._loop.remove_reader(self._fd)
            except _ssl_mod.SSLWantWriteError:
                fut = self._loop.create_future()
                self._loop.add_writer(self._fd, _set_future(fut))
                try:
                    await fut
                finally:
                    self._loop.remove_writer(self._fd)
        self._handshake_done = True
        self._loop.add_reader(self._fd, self._on_read)
        self._protocol.connection_made(self)

    # ── Read (SSL-aware) ──────────────────────────────────

    def _on_read(self):
        if self._closing:
            return
        import ssl as _ssl_mod
        try:
            data = self._ssl_sock.read(65536)
        except _ssl_mod.SSLWantReadError:
            return
        except _ssl_mod.SSLWantWriteError:
            if not self._write_buffer:
                self._loop.add_writer(self._fd, self._on_ssl_write_needed)
            return
        except (ConnectionResetError, BrokenPipeError):
            self._on_conn_lost(None)
            return
        except OSError as e:
            self._on_conn_lost(e)
            return

        if not data:
            self._on_eof()
            return

        try:
            self._protocol.data_received(data)
        except Exception:
            self._on_conn_lost(None)

    def _on_ssl_write_needed(self):
        """SSL renegotiation needs to write — attempt the read again."""
        self._loop.remove_writer(self._fd)
        self._on_read()

    # ── Write (SSL-aware) ─────────────────────────────────

    def write(self, data):
        if self._closing:
            return
        import ssl as _ssl_mod
        if isinstance(data, memoryview):
            data = bytes(data)
        elif not isinstance(data, bytes):
            data = bytes(data)
        if not self._write_buffer:
            try:
                n = self._ssl_sock.send(data)
                if n < len(data):
                    self._write_buffer += data[n:]
                    self._flush_write()
                return
            except _ssl_mod.SSLWantReadError:
                # SSL needs to read (renegotiation), register reader
                self._loop.add_reader(self._fd, self._on_ssl_write_retry)
                self._write_buffer = bytearray(data)
                return
            except _ssl_mod.SSLWantWriteError:
                pass
            except OSError as e:
                self._on_conn_lost(e)
                return
        self._write_buffer += data
        self._flush_write()

    def _on_ssl_write_retry(self):
        """SSL renegotiation needs to read before write — retry write."""
        self._loop.remove_reader(self._fd)
        buff = bytes(self._write_buffer)
        self._write_buffer = bytearray()
        self.write(buff)

    def _on_write(self):
        if self._closing:
            return
        if not self._write_buffer:
            self._loop.remove_writer(self._fd)
            return
        import ssl as _ssl_mod
        try:
            n = self._ssl_sock.send(bytes(self._write_buffer))
            self._write_buffer = self._write_buffer[n:]
        except _ssl_mod.SSLWantReadError:
            self._loop.add_reader(self._fd, self._on_ssl_write_retry)
            return
        except _ssl_mod.SSLWantWriteError:
            return
        except OSError as e:
            self._on_conn_lost(e)
            return

        if not self._write_buffer:
            self._loop.remove_writer(self._fd)

    def get_extra_info(self, name, default=None):
        if name == 'sslcontext':
            return self._ssl_context
        if name == 'ssl_object':
            return self._ssl_sock
        return super().get_extra_info(name, default)

    def _on_conn_lost(self, exc):
        if self._closing:
            return
        self._closing = True
        try:
            self._loop.remove_reader(self._fd)
        except Exception:
            pass
        try:
            self._loop.remove_writer(self._fd)
        except Exception:
            pass
        try:
            self._ssl_sock.close()
        except Exception:
            pass
        cb = getattr(self._protocol, 'connection_lost', None)
        if cb is not None:
            try:
                cb(exc)
            except Exception:
                pass

    def close(self):
        self._on_conn_lost(None)


def _set_future(fut):
    """Return a callback that resolves the given future."""
    def _cb():
        if not fut.done():
            fut.set_result(None)
    return _cb


class RusiumEventLoop(asyncio.AbstractEventLoop):
    """asyncio-compatible event loop backed by rusium's Rust engine."""

    def __init__(self, _loop=None):
        self._loop = _loop or _RustLoop()
        self._clock = time.monotonic
        self._running = False
        self._closed = False
        self._debug = False
        self._task_factory = None
        self._exception_handler = None
        self._thread_id = None
        self._current_tasks = {}

    # ─── Lifecycle ───────────────────────────────────────────

    def run_forever(self):
        if self._running:
            raise RuntimeError("Event loop already running")
        if self._closed:
            raise RuntimeError("Event loop closed")
        self._running = True
        self._thread_id = threading.get_ident()
        old_agen_hooks = sys.get_asyncgen_hooks()
        try:
            asyncio._set_running_loop(self)
            self._loop.run_forever()
        finally:
            asyncio._set_running_loop(None)
            self._running = False
            self._thread_id = None
            sys.set_asyncgen_hooks(*old_agen_hooks)

    def run_until_complete(self, future):
        if self._running:
            raise RuntimeError("Event loop already running")
        if self._closed:
            raise RuntimeError("Event loop closed")

        self._running = True
        self._thread_id = threading.get_ident()
        old_agen_hooks = sys.get_asyncgen_hooks()
        try:
            asyncio._set_running_loop(self)

            if asyncio.iscoroutine(future):
                task = self.create_task(future)
            elif isinstance(future, RusiumTask):
                task = future
            else:
                raise TypeError("Expected a coroutine or a rusium Task")

            task.add_done_callback(lambda f: self.stop())
            self._loop.run_forever()

            if task.cancelled():
                raise CancelledError
            exc = task.exception()
            if exc is not None:
                raise exc
            return task.result()
        finally:
            asyncio._set_running_loop(None)
            self._running = False
            self._thread_id = None
            sys.set_asyncgen_hooks(*old_agen_hooks)

    def stop(self):
        self._loop.stop()

    def is_running(self):
        return self._running or self._loop.is_running()

    def is_closed(self):
        return self._closed or self._loop.is_closed()

    def close(self):
        if self._running:
            raise RuntimeError("Cannot close a running event loop")
        self._closed = True
        self._loop.close()

    # ─── Time ────────────────────────────────────────────────

    def time(self):
        return self._loop.time()

    # ─── FD monitoring ───────────────────────────────────────

    def add_reader(self, fd, callback, *args):
        if args:
            cb = functools.partial(callback, *args)
        else:
            cb = callback
        self._loop.add_reader(fd, cb)

    def remove_reader(self, fd):
        self._loop.remove_reader(fd)

    def add_writer(self, fd, callback, *args):
        if args:
            cb = functools.partial(callback, *args)
        else:
            cb = callback
        self._loop.add_writer(fd, cb)

    def remove_writer(self, fd):
        self._loop.remove_writer(fd)

    # ─── Scheduling ──────────────────────────────────────────

    def call_soon(self, callback, *args, context=None):
        h = _RusiumHandle(callback, args, self, context=context)
        if context is not None:
            cb = functools.partial(context.run, callback, *args)
            self._loop.call_soon(cb, ())
        else:
            self._loop.call_soon(callback, args)
        return h

    def call_later(self, delay, callback, *args, context=None):
        when = self.time() + delay
        h = _RusiumTimerHandle(when, callback, args, self, context=context)
        if context is not None:
            cb = functools.partial(context.run, callback, *args)
            self._loop.call_later(delay, cb, ())
        else:
            self._loop.call_later(delay, callback, args)
        return h

    def call_at(self, when, callback, *args, context=None):
        delay = max(0, when - self.time())
        return self.call_later(delay, callback, *args, context=context)

    # ─── Task/Future ─────────────────────────────────────────

    def create_future(self):
        return RusiumFuture(loop=self)

    def create_task(self, coro, *, name=None, context=None):
        task = RusiumTask(coro, loop=self, name=name, context=context)
        return task

    def set_task_factory(self, factory):
        self._task_factory = factory

    def get_task_factory(self):
        return self._task_factory

    # ─── Socket operations ───────────────────────────────────

    async def sock_connect(self, sock, address):
        """Connect to a remote socket at address."""
        sock.setblocking(False)
        err = sock.connect_ex(address)
        if err != 0 and err != _errno.EINPROGRESS:
            raise OSError(err, _errno.errorcode.get(err, "UNKNOWN"))
        if err == 0:
            return  # Already connected
        fut = self.create_future()
        def _on_connect():
            err2 = sock.getsockopt(_socket.SOL_SOCKET, _socket.SO_ERROR)
            if not fut.done():
                if err2 != 0:
                    fut.set_exception(OSError(err2, _errno.errorcode.get(err2, "UNKNOWN")))
                else:
                    fut.set_result(None)
        self.add_writer(sock.fileno(), _on_connect)
        try:
            await fut
        finally:
            self.remove_writer(sock.fileno())

    async def sock_sendall(self, sock, data):
        """Send data to the socket."""
        sock.setblocking(False)
        if isinstance(data, memoryview):
            data = bytes(data)
        elif not isinstance(data, bytes):
            data = bytes(data)
        while data:
            try:
                n = sock.send(data)
                data = data[n:]
            except BlockingIOError:
                fut = self.create_future()
                def _on_write():
                    if not fut.done():
                        fut.set_result(None)
                self.add_writer(sock.fileno(), _on_write)
                try:
                    await fut
                finally:
                    self.remove_writer(sock.fileno())

    async def sock_recv(self, sock, n):
        """Receive data from the socket."""
        sock.setblocking(False)
        while True:
            try:
                return sock.recv(n)
            except BlockingIOError:
                fut = self.create_future()
                def _on_read():
                    if not fut.done():
                        fut.set_result(None)
                self.add_reader(sock.fileno(), _on_read)
                try:
                    await fut
                finally:
                    self.remove_reader(sock.fileno())

    # ─── Connection ──────────────────────────────────────────

    async def create_connection(self, protocol_factory, host=None, port=None,
                                *, ssl=None, **kwargs):
        server_hostname = kwargs.get('server_hostname')
        # Support both `ssl=` and `server_hostname=` for compatibility

        # If a pre-connected sock is provided (e.g. from aiohttp's happy eyeballs), use it
        if 'sock' in kwargs:
            sock = kwargs['sock']
            protocol = protocol_factory()
            if ssl is not None:
                ssl_hostname = server_hostname or host
                transport = _SslTransport(
                    self, protocol, sock, ssl,
                    server_hostname=ssl_hostname,
                    extra={"peername": sock.getpeername()},
                )
                await transport.do_handshake()
            else:
                extra = {"peername": sock.getpeername()}
                transport = _RawSocketTransport(self, protocol, sock, extra=extra)
            return transport, protocol

        sock = _socket.socket(_socket.AF_INET, _socket.SOCK_STREAM)
        sock.setblocking(False)
        err = sock.connect_ex((host, port))
        if err != 0 and err != _errno.EINPROGRESS:
            sock.close()
            raise OSError(err, _errno.errorcode.get(err, "UNKNOWN"))

        # Wait for connection to complete asynchronously
        fut = self.create_future()
        def _on_connect():
            err2 = sock.getsockopt(_socket.SOL_SOCKET, _socket.SO_ERROR)
            if not fut.done():
                if err2 != 0:
                    fut.set_exception(OSError(err2, _errno.errorcode.get(err2, "UNKNOWN")))
                else:
                    fut.set_result(None)
        self.add_writer(sock.fileno(), _on_connect)
        try:
            await fut
        finally:
            self.remove_writer(sock.fileno())

        extra = {"peername": (host, port)}
        protocol = protocol_factory()
        if ssl is not None:
            ssl_hostname = server_hostname or host
            transport = _SslTransport(
                self, protocol, sock, ssl,
                server_hostname=ssl_hostname,
                extra=extra,
            )
            await transport.do_handshake()
        else:
            transport = _RawSocketTransport(self, protocol, sock, extra=extra)
        return transport, protocol

    async def create_server(self, protocol_factory, host=None, port=None,
                            *, ssl=None, **kwargs):
        raise NotImplementedError("create_server not implemented yet")

    # ─── Exception handler ───────────────────────────────────

    def set_exception_handler(self, handler):
        self._exception_handler = handler

    def get_exception_handler(self):
        return self._exception_handler

    def default_exception_handler(self, context):
        msg = context.get("message", "Unhandled exception")
        exc = context.get("exception")
        if exc:
            import traceback
            msg += "\n" + "".join(
                traceback.format_exception(type(exc), exc, exc.__traceback__)
            )
        print(msg, file=sys.stderr)

    def call_exception_handler(self, context):
        if self._exception_handler:
            try:
                self._exception_handler(self, context)
            except Exception:
                pass
        else:
            self.default_exception_handler(context)

    # ─── Debug ───────────────────────────────────────────────

    def get_debug(self):
        return self._debug

    def set_debug(self, enabled):
        self._debug = enabled

    # ─── DNS / executor ─────────────────────────────────────

    async def getaddrinfo(self, host, port, *,
                          family=0, type=0, proto=0, flags=0):
        import socket as _socket
        import concurrent.futures
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            return await self._run_in_executor(
                pool, _socket.getaddrinfo, host, port, family, type, proto, flags)

    async def getnameinfo(self, sockaddr, flags=0):
        import socket as _socket
        import concurrent.futures
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            return await self._run_in_executor(
                pool, _socket.getnameinfo, sockaddr, flags)

    def _run_in_executor(self, executor, func, *args):
        import concurrent.futures
        fut = executor.submit(func, *args)
        from ._compat import Future as RusiumFuture
        result_fut = RusiumFuture(loop=self)
        def _on_done(cf):
            try:
                result_fut.set_result(cf.result())
            except Exception as e:
                result_fut.set_exception(e)
        fut.add_done_callback(_on_done)
        return result_fut

    # ─── Stubs ───────────────────────────────────────────────

    async def connect_read_pipe(self, *a, **kw):
        raise NotImplementedError

    async def connect_write_pipe(self, *a, **kw):
        raise NotImplementedError

    async def subprocess_shell(self, *a, **kw):
        raise NotImplementedError

    async def subprocess_exec(self, *a, **kw):
        raise NotImplementedError

    def add_signal_handler(self, *a, **kw):
        raise NotImplementedError

    def remove_signal_handler(self, *a, **kw):
        raise NotImplementedError

    def _make_socket_transport(self, *a, **kw):
        raise NotImplementedError

    def _make_ssl_transport(self, *a, **kw):
        raise NotImplementedError

    async def shutdown_asyncgens(self):
        """Shut down async generators (stub)."""
        pass

    async def shutdown_default_executor(self, timeout=None):
        """Shut down the default executor (stub)."""
        pass

    def _run_once(self):
        pass

    def _check_closed(self):
        if self._closed:
            raise RuntimeError("Event loop is closed")

    def __repr__(self):
        return f"<RusiumEventLoop running={self.is_running()} closed={self.is_closed()}>"


class RusiumLoopPolicy(asyncio.DefaultEventLoopPolicy):
    """Event loop policy that creates RusiumEventLoop instances."""

    def __init__(self):
        super().__init__()

    def new_event_loop(self):
        return RusiumEventLoop()

    def _loop_factory(self):
        return RusiumEventLoop()
