use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream, ToSocketAddrs};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::task::Waker;
use std::thread;

use pyo3::exceptions::{PyConnectionError, PyOSError, PyStopIteration};
use pyo3::prelude::*;

use crate::runtime;

// ---------------------------------------------------------------------------
// Thread-safe receiver wrapper
// ---------------------------------------------------------------------------

struct SharedRx<T: Send> {
    inner: Arc<Mutex<Receiver<T>>>,
}

impl<T: Send> Clone for SharedRx<T> {
    fn clone(&self) -> Self {
        Self { inner: Arc::clone(&self.inner) }
    }
}

impl<T: Send> SharedRx<T> {
    fn new(rx: Receiver<T>) -> Self {
        Self { inner: Arc::new(Mutex::new(rx)) }
    }
    fn try_recv(&self) -> Result<T, mpsc::TryRecvError> {
        self.inner.lock().unwrap().try_recv()
    }
}

fn spawn_io_thread(
    stream: TcpStream,
    read_tx: Sender<Vec<u8>>,
    write_rx: Receiver<Vec<u8>>,
    shutdown_rx: Receiver<()>,
    read_waker: Arc<Mutex<Option<Waker>>>,
) {
    let mut reader = stream.try_clone().expect("try_clone failed");
    let reader_rx = shutdown_rx; // moved into reader thread

    // Reader thread: blocking read → immediate data delivery
    thread::spawn(move || {
        reader.set_read_timeout(Some(std::time::Duration::from_millis(1))).ok();
        let mut buf = vec![0u8; 65536];
        loop {
            match reader_rx.try_recv() {
                Ok(()) | Err(mpsc::TryRecvError::Disconnected) => break,
                _ => {}
            }
            match reader.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => {
                    buf.truncate(n);
                    let _ = read_tx.send(std::mem::take(&mut buf));
                    // Wake the task waiting on this stream
                    if let Some(w) = read_waker.lock().unwrap().take() {
                        w.wake();
                    }
                    buf = vec![0u8; 65536];
                }
                Err(ref e) if e.kind() == std::io::ErrorKind::TimedOut || e.kind() == std::io::ErrorKind::WouldBlock => continue,
                Err(_) => break,
            }
        }
    });

    // Writer thread: blocking recv → efficient write
    thread::spawn(move || {
        let mut stream = stream;
        while let Ok(data) = write_rx.recv() {
            if stream.write_all(&data).is_err() { break; }
        }
    });
}

// ---------------------------------------------------------------------------
// ReadAwaitable / ReadIter — with internal buffer for partial reads
// ---------------------------------------------------------------------------

#[pyclass]
struct ReadAwaitable {
    rx: SharedRx<Vec<u8>>,
    buf: Arc<Mutex<Vec<u8>>>,
    size: usize,
    read_waker: Arc<Mutex<Option<Waker>>>,
}

#[pymethods]
impl ReadAwaitable {
    fn __await__(slf: PyRef<'_, Self>) -> PyResult<Py<ReadIter>> {
        Py::new(slf.py(), ReadIter {
            rx: slf.rx.clone(),
            buf: Arc::clone(&slf.buf),
            size: slf.size,
            done: false,
            read_waker: Arc::clone(&slf.read_waker),
        })
    }
}

#[pyclass]
struct ReadIter {
    rx: SharedRx<Vec<u8>>,
    buf: Arc<Mutex<Vec<u8>>>,
    size: usize,
    done: bool,
    read_waker: Arc<Mutex<Option<Waker>>>,
}

impl ReadIter {
    fn inner_next(&mut self) -> PyResult<Option<Vec<u8>>> {
        if self.done {
            return Err(PyStopIteration::new_err(()));
        }
        // 1. Drain buffer first (from a previous partial read)
        {
            let mut buf = self.buf.lock().unwrap();
            if !buf.is_empty() {
                let (chunk, remaining) = if buf.len() <= self.size {
                    (buf.clone(), Vec::new())
                } else {
                    (buf[..self.size].to_vec(), buf[self.size..].to_vec())
                };
                *buf = remaining;
                self.done = true;
                return Err(PyStopIteration::new_err(chunk));
            }
        }

        // 2. Try receiving from the IO thread
        loop {
            match self.rx.try_recv() {
                Ok(data) => {
                    if data.len() <= self.size {
                        self.done = true;
                        return Err(PyStopIteration::new_err(data));
                    }
                    // Partial read — stash the rest in the buffer
                    let chunk = data[..self.size].to_vec();
                    *self.buf.lock().unwrap() = data[self.size..].to_vec();
                    self.done = true;
                    return Err(PyStopIteration::new_err(chunk));
                }
                Err(mpsc::TryRecvError::Empty) => {
                    runtime::with_runtime(|rt| {
                        if let Some(waker) = rt.current_waker.take() {
                            *self.read_waker.lock().unwrap() = Some(waker.clone());
                            let deadline = std::time::Instant::now()
                                + std::time::Duration::from_millis(1);
                            rt.shared.data.lock().unwrap().timers.add(deadline, waker);
                        }
                        rt.current_waker = None;
                    });
                    return Ok(Some(Vec::new()));
                }
                Err(mpsc::TryRecvError::Disconnected) => {
                    self.done = true;
                    return Err(PyStopIteration::new_err(Vec::<u8>::new()));
                }
            }
        }
    }
}

#[pymethods]
impl ReadIter {
    fn __next__(mut slf: PyRefMut<'_, Self>) -> PyResult<Option<Vec<u8>>> {
        slf.inner_next()
    }
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> { slf }
    fn send(mut slf: PyRefMut<'_, Self>, _val: Option<Py<PyAny>>) -> PyResult<Option<Vec<u8>>> {
        slf.inner_next()
    }
}

// ---------------------------------------------------------------------------
// WriteAwaitable / WriteIter
// ---------------------------------------------------------------------------

#[pyclass]
struct WriteAwaitable {
    tx: Arc<Mutex<Sender<Vec<u8>>>>,
    data: Vec<u8>,
}

impl WriteAwaitable {
    fn from_parts(tx: Arc<Mutex<Sender<Vec<u8>>>>, data: Vec<u8>) -> Self {
        Self { tx, data }
    }
}

#[pymethods]
impl WriteAwaitable {
    fn __await__(slf: PyRef<'_, Self>) -> PyResult<Py<WriteIter>> {
        Py::new(slf.py(), WriteIter {
            tx: Arc::clone(&slf.tx),
            data: slf.data.clone(),
            done: false,
        })
    }
}

#[pyclass]
struct WriteIter {
    tx: Arc<Mutex<Sender<Vec<u8>>>>,
    data: Vec<u8>,
    done: bool,
}

impl WriteIter {
    fn inner_next(&mut self) -> PyResult<Option<usize>> {
        if self.done {
            return Err(PyStopIteration::new_err(()));
        }
        self.done = true;
        let len = self.data.len();
        match self.tx.lock().unwrap().send(self.data.clone()) {
            Ok(()) => Err(PyStopIteration::new_err(len)),
            Err(_) => Err(PyStopIteration::new_err(0usize)),
        }
    }
}

#[pymethods]
impl WriteIter {
    fn __next__(mut slf: PyRefMut<'_, Self>) -> PyResult<Option<usize>> {
        slf.inner_next()
    }
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> { slf }
    fn send(mut slf: PyRefMut<'_, Self>, _val: Option<Py<PyAny>>) -> PyResult<Option<usize>> {
        slf.inner_next()
    }
}

// ---------------------------------------------------------------------------
// PyTcpStream
// ---------------------------------------------------------------------------

#[pyclass]
pub struct PyTcpStream {
    addr: String,
    rx: SharedRx<Vec<u8>>,
    buf: Arc<Mutex<Vec<u8>>>,
    tx: Arc<Mutex<Sender<Vec<u8>>>>,
    shutdown: Arc<Mutex<Sender<()>>>,
    read_waker: Arc<Mutex<Option<Waker>>>,
}

#[pymethods]
impl PyTcpStream {
    fn read(&self, size: usize) -> ReadAwaitable {
        ReadAwaitable {
            rx: self.rx.clone(),
            buf: Arc::clone(&self.buf),
            size,
            read_waker: Arc::clone(&self.read_waker),
        }
    }

    fn write(&self, data: Vec<u8>) -> WriteAwaitable {
        WriteAwaitable::from_parts(Arc::clone(&self.tx), data)
    }

    fn close(&self) {
        let _ = self.shutdown.lock().unwrap().send(());
    }

    fn __repr__(&self) -> String {
        format!("<PyTcpStream {}>", self.addr)
    }
}

// ---------------------------------------------------------------------------
// AcceptAwaitable / AcceptIter (stub)
// ---------------------------------------------------------------------------

#[pyclass]
struct AcceptAwaitable {
    rx: SharedRx<(Vec<u8>, String)>,
}

impl AcceptAwaitable {
    fn from_parts(rx: SharedRx<(Vec<u8>, String)>) -> Self {
        Self { rx }
    }
}

#[pymethods]
impl AcceptAwaitable {
    fn __await__(slf: PyRef<'_, Self>) -> PyResult<Py<AcceptIter>> {
        Py::new(slf.py(), AcceptIter { rx: slf.rx.clone(), done: false })
    }
}

#[pyclass]
struct AcceptIter {
    rx: SharedRx<(Vec<u8>, String)>,
    done: bool,
}

impl AcceptIter {
    fn inner_next(&mut self) -> PyResult<Option<Py<PyAny>>> {
        Err(PyStopIteration::new_err(()))
    }
}

#[pymethods]
impl AcceptIter {
    fn __next__(mut slf: PyRefMut<'_, Self>) -> PyResult<Option<Py<PyAny>>> {
        slf.inner_next()
    }
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> { slf }
    fn send(mut slf: PyRefMut<'_, Self>, _val: Option<Py<PyAny>>) -> PyResult<Option<Py<PyAny>>> {
        slf.inner_next()
    }
}

// ---------------------------------------------------------------------------
// PyTcpListener
// ---------------------------------------------------------------------------

#[pyclass]
pub struct PyTcpListener {
    addr: String,
    shutdown: Arc<Mutex<Sender<()>>>,
}

#[pymethods]
impl PyTcpListener {
    fn __repr__(&self) -> String {
        format!("<PyTcpListener {}>", self.addr)
    }
}

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

#[pyfunction]
pub fn open_connection(_py: Python<'_>, host: String, port: u16) -> PyResult<PyTcpStream> {
    let addr_str = format!("{host}:{port}");
    let addr = addr_str
        .to_socket_addrs()
        .map_err(|e| PyOSError::new_err(format!("invalid address: {e}")))?
        .next()
        .ok_or_else(|| PyOSError::new_err("no address resolved"))?;

    let (read_tx, read_rx) = mpsc::channel();
    let (write_tx, write_rx) = mpsc::channel();
    let (shutdown_tx, shutdown_rx) = mpsc::channel();

    let stream = TcpStream::connect(addr)
        .map_err(|e| PyConnectionError::new_err(format!("{e}")))?;

    let read_waker: Arc<Mutex<Option<Waker>>> = Arc::new(Mutex::new(None));
    let buf: Arc<Mutex<Vec<u8>>> = Arc::new(Mutex::new(Vec::new()));

    spawn_io_thread(stream, read_tx, write_rx, shutdown_rx, Arc::clone(&read_waker));

    Ok(PyTcpStream {
        addr: addr_str,
        rx: SharedRx::new(read_rx),
        buf,
        tx: Arc::new(Mutex::new(write_tx)),
        shutdown: Arc::new(Mutex::new(shutdown_tx)),
        read_waker,
    })
}

#[pyfunction]
pub fn start_server(
    _py: Python<'_>,
    _handler: Py<PyAny>,
    host: String,
    port: u16,
) -> PyResult<PyTcpListener> {
    let addr_str = format!("{host}:{port}");
    let addr = addr_str
        .to_socket_addrs()
        .map_err(|e| PyOSError::new_err(format!("invalid address: {e}")))?
        .next()
        .ok_or_else(|| PyOSError::new_err("no address resolved"))?;

    TcpListener::bind(addr)
        .map_err(|e| PyOSError::new_err(format!("bind error: {e}")))?;

    let (shutdown_tx, _shutdown_rx) = mpsc::channel::<()>();

    Ok(PyTcpListener {
        addr: addr_str,
        shutdown: Arc::new(Mutex::new(shutdown_tx)),
    })
}
