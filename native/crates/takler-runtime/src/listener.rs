//! Explicitly enabled loopback transport. One bounded request per connection.
//! Only a manager can load a definition. A job can only report on its attempt.

mod waits;
use crate::{
    Endpoint, MAX_PAYLOAD, Progress, Response, request::RESULT_SIZE, service::RESULT_FULL,
};
use serde::Deserialize;
use serde_json::json;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::{
    Arc, RwLock,
    atomic::{AtomicBool, Ordering},
};
use std::thread::{Builder, JoinHandle};
use std::time::{Duration, Instant};
use subtle::ConstantTimeEq;
use takler_core::{Error, JobPassword};
use waits::Waits;

const READERS: usize = 4;
const DEADLINE: Duration = Duration::from_secs(3);
const MAX_FRAME: usize = 32 * 1024 * 1024;
const DENIED: Error = Error::State("access denied");
const INVALID: Error = Error::State("invalid command frame");

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Child {
    attempt: u64,
    progress: Progress,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Wait {
    epoch: u64,
    timeout_ms: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Page {
    start: usize,
    limit: usize,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ExportRequest {
    start: Option<usize>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Detail {
    path: String,
    start: usize,
    limit: usize,
}

pub struct Listener {
    address: SocketAddr,
    endpoint: Endpoint,
    token: Arc<RwLock<JobPassword>>,
    stopping: Arc<AtomicBool>,
    workers: Vec<JoinHandle<()>>,
    waits: Arc<Waits>,
}

fn valid_key(token: &JobPassword) -> bool {
    token.expose().len() == 64 && token.expose().bytes().all(|b| b.is_ascii_hexdigit())
}

impl Listener {
    pub fn bind(
        endpoint: Endpoint,
        address: SocketAddr,
        token: JobPassword,
    ) -> Result<Self, Error> {
        if !address.ip().is_loopback() || !valid_key(&token) {
            return Err(Error::State(
                "expected a loopback address and 64 hexadecimal token characters",
            ));
        }
        let socket = Arc::new(
            TcpListener::bind(address).map_err(|_| Error::State("cannot bind service listener"))?,
        );
        let address = socket
            .local_addr()
            .map_err(|_| Error::State("cannot identify service address"))?;
        let mut listener = Self {
            address,
            endpoint: endpoint.clone(),
            token: Arc::new(RwLock::new(token)),
            stopping: Arc::default(),
            workers: Vec::new(),
            waits: Arc::default(),
        };
        let queue = listener.waits.clone();
        let stop = listener.stopping.clone();
        let owner = endpoint.clone();
        listener.workers.push(
            Builder::new()
                .name("takler-replies".into())
                .spawn(move || queue.run(&owner, &stop))
                .map_err(|_| Error::State("cannot start wait dispatcher"))?,
        );
        for n in 0..READERS {
            let socket = socket.clone();
            let client = endpoint.clone();
            let stop = listener.stopping.clone();
            let token = listener.token.clone();
            let waits = listener.waits.clone();
            let thread = Builder::new()
                .name(format!("takler-listener-{n}"))
                .spawn(move || {
                    while !stop.load(Ordering::Acquire) {
                        match socket.accept() {
                            Ok((mut stream, peer)) => {
                                if stop.load(Ordering::Acquire) {
                                    break;
                                }
                                if peer.ip().is_loopback() {
                                    let _ = serve(&mut stream, &client, &token, &waits);
                                }
                            }
                            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                            Err(_) => break,
                        }
                    }
                })
                .map_err(|_| Error::State("cannot start listener worker"))?;
            listener.workers.push(thread);
        }
        Ok(listener)
    }

    pub fn address(&self) -> SocketAddr {
        self.address
    }

    /// Wait for already admitted management work. Do not hold this lock
    /// during socket IO or while reading a child report.
    pub fn rotate_token(&self, token: JobPassword) -> Result<(), Error> {
        if !valid_key(&token) {
            return Err(Error::State("invalid management key"));
        }
        let mut current = self.token.write().map_err(|_| DENIED)?;
        if bool::from(current.expose().as_bytes().ct_eq(token.expose().as_bytes())) {
            return Err(Error::State("expected a different management key"));
        }
        self.endpoint.revoke_readers()?;
        self.waits.revoke(&self.endpoint)?;
        *current = token;
        Ok(())
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        self.stopping.store(true, Ordering::Release);
        self.endpoint.interrupt_waits();
        // Wake each outstanding accept. Busy workers have their own deadline
        // and recheck the shutdown flag before accepting a new connection.
        for _ in self.workers.iter().skip(1) {
            let _ = TcpStream::connect_timeout(&self.address, Duration::from_millis(100));
        }
        for worker in self.workers.drain(..) {
            let _ = worker.join();
        }
    }
}

fn read_frame(stream: &mut TcpStream, mut buffer: &mut [u8], limit: Instant) -> Result<(), Error> {
    while !buffer.is_empty() {
        let left = limit
            .checked_duration_since(Instant::now())
            .ok_or(INVALID)?;
        stream.set_read_timeout(Some(left)).map_err(|_| INVALID)?;
        let read = stream.read(buffer).map_err(|_| INVALID)?;
        if read == 0 {
            return Err(INVALID);
        }
        buffer = &mut buffer[read..];
    }
    Ok(())
}

fn receive(
    stream: &mut TcpStream,
    client: &Endpoint,
    token: &RwLock<JobPassword>,
    waits: &Waits,
    limit: Instant,
) -> Result<Option<Response>, Error> {
    // TK01 | role | credential (64 ASCII bytes) | u32 BE | UTF-8 JSON
    let mut header = [0u8; 73];
    read_frame(stream, &mut header, limit)?;
    if &header[..4] != b"TK01" {
        return Err(INVALID);
    }
    let given = &header[5..69];
    let role = header[4];
    let max = match role {
        b'M' => MAX_FRAME,
        b'W' | b'V' | b'E' => 128,
        b'D' | b'R' => 32 * 1024,
        b'C' => MAX_PAYLOAD + 4096,
        _ => return Err(INVALID),
    };
    let size = u32::from_be_bytes(header[69..].try_into().unwrap()) as usize;
    if size == 0 || size > max {
        return Err(INVALID);
    }
    let manager = matches!(role, b'M' | b'W');
    let authorize = || {
        let held = token.read().map_err(|_| DENIED)?;
        if !bool::from(given.ct_eq(held.expose().as_bytes())) {
            return Err(DENIED);
        }
        Ok(held)
    };
    if manager && authorize().is_err() {
        // Discard the bounded frame without decoding it. Closing a socket
        // with unread input can reset the peer before it receives the error.
        let mut discard = [0_u8; 4096];
        let mut left = size;
        while left != 0 {
            let n = left.min(discard.len());
            read_frame(stream, &mut discard[..n], limit)?;
            left -= n;
        }
        return Err(DENIED);
    }
    let mut body = vec![0; size];
    read_frame(stream, &mut body, limit)?;
    // Rotation may have occurred after the header. Serialize admission
    // through the final owner decision, never through a slow network write.
    let _authority = manager.then(authorize).transpose()?;
    let answer = match role {
        b'M' => client.control(&body, false),
        b'V' => {
            // A view key cannot select a scope, request another operation,
            // release the manager's lease or authorize further captures.
            let page: Page = serde_json::from_slice(&body).map_err(|_| INVALID)?;
            let key = std::str::from_utf8(given).map_err(|_| DENIED)?;
            client
                .read_page(key, page.start, page.limit)
                .map_err(|_| DENIED)
        }
        b'E' => {
            let read: ExportRequest = serde_json::from_slice(&body).map_err(|_| INVALID)?;
            let key = std::str::from_utf8(given).map_err(|_| DENIED)?;
            client.read_export(key, read.start)
        }
        b'R' => {
            let read = serde_json::from_slice(&body).map_err(|_| INVALID)?;
            let key = std::str::from_utf8(given).map_err(|_| DENIED)?;
            client.read_watch(key, read, size)
        }
        b'D' => {
            let item: Detail = serde_json::from_slice(&body).map_err(|_| INVALID)?;
            let key = std::str::from_utf8(given).map_err(|_| DENIED)?;
            client
                .read_detail(key, item.path, item.start, item.limit)
                .map_err(|_| DENIED)
        }
        b'W' => {
            let args: Wait = serde_json::from_slice(&body).map_err(|_| INVALID)?;
            waits.push(client, stream, args, limit)?;
            return Ok(None);
        }
        _ => {
            let args: Child = serde_json::from_slice(&body).map_err(|_| INVALID)?;
            let pw = JobPassword::new(std::str::from_utf8(given).map_err(|_| DENIED)?.into());
            client
                .progress(args.attempt, pw, args.progress)
                .map_err(|e| match e {
                    RESULT_SIZE | RESULT_FULL => e,
                    _ => DENIED,
                })
        }
    }?;
    Ok(Some(answer))
}

fn serve(
    stream: &mut TcpStream,
    client: &Endpoint,
    token: &RwLock<JobPassword>,
    waits: &Waits,
) -> io::Result<()> {
    let limit = Instant::now() + DEADLINE;
    match receive(stream, client, token, waits, limit) {
        Ok(None) => Ok(()),
        Ok(Some(answer)) => reply(stream, limit, Ok(answer)),
        Err(error) => reply(stream, limit, Err(error)),
    }
}

fn reply(
    stream: &mut TcpStream,
    limit: Instant,
    result: Result<Response, Error>,
) -> io::Result<()> {
    let mut body = match result {
        Ok(answer) => serde_json::to_vec(&answer)?,
        Err(e @ (RESULT_SIZE | RESULT_FULL)) => {
            serde_json::to_vec(&json!({"code":"result_rejected","error":e.to_string()}))?
        }
        Err(e) => serde_json::to_vec(&json!({"error":e.to_string()}))?,
    };
    if body.len() > MAX_FRAME {
        body = br#"{"error":"response too large"}"#.to_vec();
    }
    let length = (body.len() as u32).to_be_bytes();
    for mut buffer in [&length[..], body.as_slice()] {
        while !buffer.is_empty() {
            let remaining = limit
                .checked_duration_since(Instant::now())
                .ok_or(io::ErrorKind::TimedOut)?;
            stream.set_write_timeout(Some(remaining))?;
            let count = stream.write(buffer)?;
            if count == 0 {
                return Err(io::ErrorKind::WriteZero.into());
            }
            buffer = &buffer[count..];
        }
    }
    Ok(())
}
