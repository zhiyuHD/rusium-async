pub mod socket;

use std::io;
use std::os::fd::OwnedFd;

pub struct TcpStream {
    pub(crate) fd: OwnedFd,
}

impl TcpStream {
    pub fn connect(_addr: &std::net::SocketAddr) -> io::Result<Self> {
        Err(io::Error::new(io::ErrorKind::Unsupported, "direct connect not implemented; use rusium.open_connection()"))
    }
}
