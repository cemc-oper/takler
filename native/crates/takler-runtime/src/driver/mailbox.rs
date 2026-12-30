//! The writer wakes workers and observers independently. A slow worker never
//! holds the writer's lock while executing a task or waiting on its result.

use crate::{Channel, Notice};
use serde::Serialize;
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use takler_core::Error;

pub(super) const CLOSED: Error = Error::State("service is closed");
pub(super) const BUSY: Error = Error::State("service command queue is full");
const LIMIT: usize = 64;
const MAX_WAITS: usize = 64;
const BYTE_LIMIT: usize = 32 * 1024 * 1024;

#[derive(Default)]
struct State {
    epoch: u64,
    stopped: bool,
    jobs: [VecDeque<Notice>; 2],
    commands: BTreeMap<u64, Instant>,
    sequence: u64,
    bytes: usize,
    full: u64,
    waits: usize,
    wait_rejected: u64,
    wait_change: u64,
}

#[derive(Serialize)]
pub(super) struct Backlog {
    commands: usize,
    bytes: usize,
    rejected: u64,
    waiters: usize,
    wait_capacity: usize,
    wait_rejected: u64,
    oldest_ms: u128,
    python: usize,
    shell: usize,
}

#[derive(Default)]
pub(super) struct Mailbox {
    state: Mutex<State>,
    changed: Condvar,
    remote: Condvar,
    available: [Condvar; 2],
}

pub(super) struct Permit {
    mailbox: Arc<Mailbox>,
    key: u64,
    bytes: usize,
}

impl Drop for Permit {
    fn drop(&mut self) {
        let mut s = self.mailbox.lock();
        s.bytes -= self.bytes;
        s.commands.remove(&self.key);
    }
}

impl Mailbox {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Account the original frame before decoding or entering the writer.
    /// The remaining channel positions are reserved for worker feedback.
    pub(super) fn admit(self: &Arc<Self>, bytes: usize) -> Result<Permit, Error> {
        let mut s = self.lock();
        if s.stopped {
            return Err(CLOSED);
        }
        if s.commands.len() >= LIMIT || bytes > BYTE_LIMIT - s.bytes {
            s.full += 1;
            return Err(BUSY);
        }
        s.bytes += bytes;
        s.sequence += 1;
        let key = s.sequence;
        s.commands.insert(key, Instant::now());
        Ok(Permit {
            mailbox: self.clone(),
            key,
            bytes,
        })
    }

    pub(super) fn backlog(&self) -> Backlog {
        let s = self.lock();
        Backlog {
            commands: s.commands.len(),
            bytes: s.bytes,
            rejected: s.full,
            waiters: s.waits,
            wait_capacity: MAX_WAITS,
            wait_rejected: s.wait_rejected,
            oldest_ms: s
                .commands
                .first_key_value()
                .map_or(0, |(_, when)| when.elapsed().as_millis()),
            python: s.jobs[Channel::Python as usize].len(),
            shell: s.jobs[Channel::Shell as usize].len(),
        }
    }

    pub(super) fn publish(&self, epoch: u64, notices: Vec<Notice>) {
        let mut s = self.lock();
        for notice in notices {
            let lane = notice.channel as usize;
            // There is one notice per reserved executor slot.
            s.jobs[lane].push_back(notice);
            debug_assert!(s.jobs[lane].len() <= LIMIT);
            self.available[lane].notify_one();
        }
        if epoch != s.epoch {
            s.epoch = epoch;
            self.changed.notify_all();
            if s.waits != 0 {
                self.remote.notify_all();
            }
        }
    }

    pub(super) fn receive(
        &self,
        channel: Channel,
        timeout: Duration,
    ) -> Result<Option<Notice>, Error> {
        let lane = channel as usize;
        let (mut s, _) = self.available[lane]
            .wait_timeout_while(self.lock(), timeout, |s| {
                !s.stopped && s.jobs[lane].is_empty()
            })
            .map_err(|_| CLOSED)?;
        if s.stopped {
            return Err(CLOSED);
        }
        Ok(s.jobs[lane].pop_front())
    }

    pub(super) fn wait(&self, epoch: u64, timeout: Duration) -> Result<u64, Error> {
        let (s, _) = self
            .changed
            .wait_timeout_while(self.lock(), timeout, |s| !s.stopped && s.epoch == epoch)
            .map_err(|_| CLOSED)?;
        if s.stopped {
            return Err(CLOSED);
        }
        Ok(s.epoch)
    }

    pub(super) fn close(&self) {
        let mut s = self.lock();
        s.stopped = true;
        self.remote.notify_all();
        self.changed.notify_all();
        for lane in &self.available {
            lane.notify_all();
        }
    }
}

// Remote waits share a notifier, not the writer's command channel. A
// permit spans both the pending socket and its small in-flight reply.
pub(crate) struct WaitPermit(Arc<Mailbox>);

impl Drop for WaitPermit {
    fn drop(&mut self) {
        self.0.lock().waits -= 1;
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Signal {
    pub(crate) epoch: u64,
    change: u64,
}

impl super::Endpoint {
    pub(crate) fn park_wait(&self) -> Result<WaitPermit, Error> {
        let mut s = self.mailbox.lock();
        if s.stopped {
            return Err(CLOSED);
        }
        if s.waits >= MAX_WAITS {
            s.wait_rejected += 1;
            return Err(Error::State("wait capacity reached"));
        }
        s.waits += 1;
        s.wait_change = s.wait_change.wrapping_add(1);
        self.mailbox.remote.notify_all();
        Ok(WaitPermit(self.mailbox.clone()))
    }

    pub(crate) fn interrupt_waits(&self) {
        let mut s = self.mailbox.lock();
        s.wait_change = s.wait_change.wrapping_add(1);
        self.mailbox.remote.notify_all();
    }

    /// No polling when there are no sockets. A newly queued earlier
    /// deadline, revocation or shutdown must also wake the dispatcher.
    pub(crate) fn wait_signal(
        &self,
        previous: Option<Signal>,
        due: Option<Instant>,
    ) -> Result<Signal, Error> {
        let mut guard = self.mailbox.lock();
        if let Some(old) = previous {
            let idle = |s: &mut State| {
                !s.stopped && s.wait_change == old.change && (due.is_none() || old.epoch == s.epoch)
            };
            guard = if let Some(limit) = due {
                self.mailbox
                    .remote
                    .wait_timeout_while(
                        guard,
                        limit.saturating_duration_since(Instant::now()),
                        idle,
                    )
                    .map_err(|_| CLOSED)?
                    .0
            } else {
                self.mailbox
                    .remote
                    .wait_while(guard, idle)
                    .map_err(|_| CLOSED)?
            };
        }
        if guard.stopped {
            return Err(CLOSED);
        }
        Ok(Signal {
            epoch: guard.epoch,
            change: guard.wait_change,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wait_capacity_is_separate_from_management_and_counts_in_flight_replies() {
        let runtime = crate::Runtime::start(0, 0).unwrap();
        let ep = runtime.endpoint();
        let mut tickets: Vec<_> = (0..MAX_WAITS).map(|_| ep.park_wait().unwrap()).collect();
        assert!(matches!(
            ep.park_wait(),
            Err(Error::State("wait capacity reached"))
        ));
        let queue = ep.request(br#"{"op":"status"}"#).unwrap().value["queue"].clone();
        assert_eq!(queue["waiters"], MAX_WAITS);
        assert_eq!(queue["wait_rejected"], 1);
        assert_eq!(queue["rejected"], 0);
        tickets.pop();
        drop(ep.park_wait().unwrap());
        drop(tickets);
        assert_eq!(ep.mailbox.backlog().waiters, 0);
        runtime.close().unwrap();
        assert!(ep.park_wait().is_err());
    }

    #[test]
    fn limits_cover_pending_decode_and_recover_on_drop() {
        let mailbox = Arc::new(Mailbox::default());
        let full = mailbox.admit(BYTE_LIMIT).unwrap();
        assert!(matches!(mailbox.admit(1), Err(BUSY)));
        drop(full);
        let small: Vec<_> = (0..LIMIT).map(|_| mailbox.admit(8).unwrap()).collect();
        assert!(matches!(mailbox.admit(1), Err(BUSY)));
        assert_eq!(mailbox.backlog().bytes, LIMIT * 8);
        assert_eq!(mailbox.backlog().rejected, 2);
        drop(small);
        assert_eq!(mailbox.backlog().bytes, 0);
        mailbox.close();
        assert!(matches!(mailbox.admit(1), Err(CLOSED)));
        assert!(mailbox.receive(Channel::Python, Duration::ZERO).is_err());
    }
}
