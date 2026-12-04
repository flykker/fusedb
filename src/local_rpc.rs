//! Loopback-only diagnostic RPC. The normal SQL path does not use this.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::time::{Duration, Instant};

use serde::{Serialize, de::DeserializeOwned};

const MAX_FRAME: usize = crate::DEFAULT_SEGMENT_BYTES as usize + 64 * 1024;
pub(crate) const TIMEOUT: Duration = Duration::from_secs(30);

pub(crate) fn lock(path: &Path) -> io::Result<File> {
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(path)?;
    file.try_lock().map_err(io::Error::from)?;
    Ok(file)
}

pub(crate) struct Listener {
    pub socket: TcpListener,
    path: std::path::PathBuf,
    _lock: File,
}

impl Listener {
    pub fn bind(path: &Path) -> io::Result<Self> {
        let lock = lock(&path.with_extension("lock"))?;
        let socket = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        socket.set_nonblocking(true)?;
        let tmp = path.with_extension("tmp");
        fs::write(&tmp, socket.local_addr()?.to_string())?;
        fs::rename(tmp, path)?;
        Ok(Self {
            socket,
            path: path.into(),
            _lock: lock,
        })
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

pub(crate) fn connect(path: &Path) -> io::Result<TcpStream> {
    let address: SocketAddr = fs::read_to_string(path)?
        .parse()
        .map_err(io::Error::other)?;
    if !address.ip().is_loopback() {
        return Err(crate::invalid_data("diagnostic endpoint must be loopback"));
    }
    let stream = TcpStream::connect_timeout(&address, Duration::from_millis(250))?;
    configure(&stream)?;
    Ok(stream)
}

pub(crate) fn configure(stream: &TcpStream) -> io::Result<()> {
    stream.set_nodelay(true)?;
    stream.set_read_timeout(Some(TIMEOUT))?;
    stream.set_write_timeout(Some(TIMEOUT))
}

pub(crate) fn exchange<T: Serialize, R: DeserializeOwned>(
    path: &Path,
    request: &T,
) -> io::Result<R> {
    let mut stream = connect(path)?;
    send(&mut stream, request)?;
    receive(&mut stream)
}

pub(crate) fn send(stream: &mut TcpStream, value: &impl Serialize) -> io::Result<()> {
    let bytes = postcard::to_allocvec(value).map_err(io::Error::other)?;
    if bytes.len() > MAX_FRAME {
        return Err(crate::invalid_data("diagnostic RPC frame too large"));
    }
    stream.write_all(&(bytes.len() as u32).to_le_bytes())?;
    stream.write_all(&bytes)
}

pub(crate) fn receive<T: DeserializeOwned>(stream: &mut TcpStream) -> io::Result<T> {
    use std::io::ErrorKind;

    // A trickling client gets one deadline for the entire request frame.
    fn read(stream: &mut TcpStream, mut buffer: &mut [u8], deadline: Instant) -> io::Result<()> {
        while !buffer.is_empty() {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(io::Error::new(
                    ErrorKind::TimedOut,
                    "diagnostic RPC deadline",
                ));
            }
            stream.set_read_timeout(Some(remaining))?;
            match stream.read(buffer) {
                Ok(0) => return Err(ErrorKind::UnexpectedEof.into()),
                Ok(count) => buffer = &mut buffer[count..],
                Err(error) if error.kind() == ErrorKind::Interrupted => (),
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    let deadline = Instant::now() + TIMEOUT;
    let mut header = [0; 4];
    read(stream, &mut header, deadline)?;
    let len = u32::from_le_bytes(header) as usize;
    if len == 0 || len > MAX_FRAME {
        return Err(crate::invalid_data("invalid diagnostic RPC frame length"));
    }
    let mut bytes = vec![0; len];
    read(stream, &mut bytes, deadline)?;
    let (value, tail) = postcard::take_from_bytes(&bytes).map_err(io::Error::other)?;
    if !tail.is_empty() {
        return Err(crate::invalid_data("trailing diagnostic RPC bytes"));
    }
    Ok(value)
}
