use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream, ToSocketAddrs};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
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
) {
    thread::spawn(move || {
        stream.set_nonblocking(false).ok();
        let mut stream = stream;
        loop {
            if shutdown_rx.try_recv().is_ok() { break; }
            if let Ok(data) = write_rx.try_recv() {
                let _ = stream.write_all(&data);
            }
            let mut buf = vec![0u8; 4096];
            match stream.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => { buf.truncate(n); let _ = read_tx.send(buf); }
                Err(_) => break,
            }
        }
    });
}

// ---------------------------------------------------------------------------
// ReadAwaitable / ReadIter
// ---------------------------------------------------------------------------

#[pyclass]
struct ReadAwaitable {
    rx: SharedRx<Vec<u8>>,
    size: usize,
}

impl ReadAwaitable {
    fn from_parts(rx: SharedRx<Vec<u8>>, size: usize) -> Self {
        Self { rx, size }
    }
}

#[pymethods]
impl ReadAwaitable {
    fn __await__(slf: PyRef<'_, Self>) -> PyResult<Py<ReadIter>> {
        Py::new(slf.py(), ReadIter {
            rx: slf.rx.clone(),
            size: slf.size,
            done: false,
        })
    }
}

#[pyclass]
struct ReadIter {
    rx: SharedRx<Vec<u8>>,
    size: usize,
    done: bool,
}

impl ReadIter {
    fn inner_next(&mut self) -> PyResult<Option<Vec<u8>>> {
        if self.done {
            return Err(PyStopIteration::new_err(()));
        }
        match self.rx.try_recv() {
            Ok(data) => {
                self.done = true;
                let len = data.len().min(self.size);
                Err(PyStopIteration::new_err(data[..len].to_vec()))
            }
            Err(mpsc::TryRecvError::Empty) => {
                runtime::with_runtime(|rt| {
                    if let Some(waker) = rt.current_waker.take() {
                        let deadline = std::time::Instant::now()
                            + std::time::Duration::from_millis(5);
                        rt.shared.data.lock().unwrap().timers.add(deadline, waker);
                        let val: u64 = 1;
                        unsafe {
                            libc::write(rt.shared.wake_fd, &val as *const u64 as *const libc::c_void, 8);
                        }
                    }
                    rt.current_waker = None;
                });
                Ok(None)
            }
            Err(mpsc::TryRecvError::Disconnected) => {
                self.done = true;
                Err(PyStopIteration::new_err(Vec::<u8>::new()))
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
    tx: Arc<Mutex<Sender<Vec<u8>>>>,
    shutdown: Arc<Mutex<Sender<()>>>,
}

#[pymethods]
impl PyTcpStream {
    fn read(&self, size: usize) -> ReadAwaitable {
        ReadAwaitable::from_parts(self.rx.clone(), size)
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

    spawn_io_thread(stream, read_tx, write_rx, shutdown_rx);

    Ok(PyTcpStream {
        addr: addr_str,
        rx: SharedRx::new(read_rx),
        tx: Arc::new(Mutex::new(write_tx)),
        shutdown: Arc::new(Mutex::new(shutdown_tx)),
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
