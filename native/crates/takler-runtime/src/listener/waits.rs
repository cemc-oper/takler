//! One bounded set of authenticated long polls per listener. Listener
//! workers are available for ordinary commands while sockets are waiting.
use super::{DENIED, INVALID, Wait, reply};
use crate::{Endpoint, Response, driver::WaitPermit};
use serde_json::Value;
use std::{
    net::TcpStream,
    sync::{
        Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use takler_core::Error;

struct Pending {
    stream: TcpStream,
    epoch: u64,
    due: Instant,
    deadline: Instant,
    revoked: bool,
    _permit: WaitPermit,
}

#[derive(Default)]
pub(super) struct Waits(Mutex<Vec<Pending>>);

impl Waits {
    pub(super) fn push(
        &self,
        client: &Endpoint,
        stream: &TcpStream,
        args: Wait,
        deadline: Instant,
    ) -> Result<(), Error> {
        let stream = stream.try_clone().map_err(|_| INVALID)?;
        let mut queue = self.0.lock().map_err(|_| INVALID)?;
        // The notifier and queue are sampled under this same lock. In
        // particular, a notification cannot arrive before the entry is seen.
        let permit = client.park_wait()?;
        queue.push(Pending {
            stream,
            epoch: args.epoch,
            deadline,
            due: deadline.min(Instant::now() + Duration::from_millis(args.timeout_ms.min(250))),
            revoked: false,
            _permit: permit,
        });
        Ok(())
    }

    pub(super) fn revoke(&self, client: &Endpoint) -> Result<(), Error> {
        for wait in self.0.lock().map_err(|_| INVALID)?.iter_mut() {
            wait.revoked = true;
        }
        client.interrupt_waits();
        Ok(())
    }

    pub(super) fn run(&self, client: &Endpoint, stop: &AtomicBool) {
        loop {
            let mut queue = self.0.lock().unwrap_or_else(|e| e.into_inner());
            let Ok(signal) = client.wait_signal(None, None) else {
                queue.clear();
                return;
            };
            if stop.load(Ordering::Acquire) {
                queue.clear();
                return;
            }
            let now = Instant::now();
            let ready: Vec<_> = queue
                .extract_if(.., |w| w.revoked || signal.epoch != w.epoch || now >= w.due)
                .collect();
            let due = queue.iter().map(|w| w.due).min();
            drop(queue);
            for mut w in ready {
                let answer = if w.revoked {
                    Err(DENIED)
                } else {
                    Ok(Response {
                        epoch: signal.epoch,
                        value: Value::Null,
                    })
                };
                // This frame is tiny. A client that will not accept a reply
                // must never stall other waiters or the single writer.
                if w.stream.set_nonblocking(true).is_ok() {
                    let _ = reply(&mut w.stream, w.deadline, answer);
                }
            }
            if client.wait_signal(Some(signal), due).is_err() {
                self.0.lock().unwrap_or_else(|e| e.into_inner()).clear();
                return;
            }
        }
    }
}
