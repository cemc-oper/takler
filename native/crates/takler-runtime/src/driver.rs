//! A bounded command channel is the only mutable entry to the service.
//! The owner thread has no interpreter dependency and never calls a worker.

mod checkpoint;
mod mailbox;
mod timing;
mod views;
mod watch;
use crate::{
    Channel, CommandExit, CommandReceipt, Implementation, MAX_PAYLOAD, Moment, Notice, Progress,
    Request, Service, Work,
};
use crate::{journal::Journal, service::history::Change};
pub(crate) use mailbox::WaitPermit;
use mailbox::{BUSY, CLOSED, Mailbox, Permit};
use serde::Serialize;
use serde_json::{Value, json};
use std::path::Path;
use std::sync::{
    Arc, Mutex,
    mpsc::{Receiver, RecvTimeoutError, SyncSender, TrySendError, sync_channel},
};
use std::thread::{Builder, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use takler_core::{Error, JobPassword};

#[derive(Debug, Serialize)]
pub struct Response {
    pub epoch: u64,
    pub value: Value,
}

enum Action {
    Command(Request, bool, Option<String>),
    Register(Implementation, Channel, bool),
    PruneTasks(Vec<Implementation>),
    Launch(Notice),
    Exit(Notice, CommandReceipt),
    Update(u64, JobPassword, Progress),
    Cancelled(u64),
    RevokeReaders,
    Park,
    Close,
}

enum Answer {
    Data(Response),
    Work(Option<Box<Work>>),
    Page(Arc<crate::Snapshot>, usize, usize),
    Export(Arc<crate::Export>, usize),
    WatchPage(Arc<watch::Batch>, usize, usize),
    Detail(Arc<crate::Snapshot>, String, usize, usize),
    Retired(Vec<String>),
}

struct Message {
    action: Action,
    queued: Instant,
    reply: SyncSender<Result<Answer, Error>>,
    _permit: Option<Permit>,
}

#[derive(Clone)]
pub struct Endpoint {
    tx: SyncSender<Message>,
    mailbox: Arc<Mailbox>,
    durable: bool,
}

impl Endpoint {
    fn exchange(&self, action: Action, permit: Option<Permit>) -> Result<Answer, Error> {
        let (tx, rx) = sync_channel(1);
        let reserved = permit.is_none();
        let message = Message {
            action,
            queued: Instant::now(),
            reply: tx,
            _permit: permit,
        };
        if reserved {
            self.tx.send(message).map_err(|_| CLOSED)?;
        } else {
            self.tx.try_send(message).map_err(|e| match e {
                TrySendError::Disconnected(_) => CLOSED,
                TrySendError::Full(_) => BUSY,
            })?;
        }
        rx.recv().map_err(|_| CLOSED)?
    }

    fn call(&self, action: Action, permit: Option<Permit>) -> Result<Response, Error> {
        match self.exchange(action, permit)? {
            Answer::Data(data) => Ok(data),
            // Materialize the bounded public page on the caller's thread.
            Answer::Page(snapshot, start, limit) => Ok(Response {
                epoch: snapshot.epoch(),
                value: snapshot.page(start, limit)?,
            }),
            Answer::Export(export, start) => Ok(Response {
                epoch: export.epoch(),
                value: export.chunk(start)?,
            }),
            Answer::WatchPage(batch, start, limit) => Ok(Response {
                epoch: batch.view.epoch(),
                value: batch.page(start, limit)?,
            }),
            Answer::Detail(snapshot, path, start, limit) => Ok(Response {
                epoch: snapshot.epoch(),
                value: snapshot.detail_chunk(&path, start, limit)?,
            }),
            Answer::Work(_) | Answer::Retired(_) => Err(Error::State("unexpected work response")),
        }
    }

    pub fn request(&self, data: &[u8]) -> Result<Response, Error> {
        self.control(data, true)
    }

    pub(crate) fn revoke_readers(&self) -> Result<(), Error> {
        self.call(Action::RevokeReaders, None).map(drop)
    }

    pub(crate) fn control(&self, data: &[u8], local: bool) -> Result<Response, Error> {
        let permit = self.mailbox.admit(data.len())?;
        let request: Request =
            serde_json::from_slice(data).map_err(|_| Error::State("invalid service command"))?;
        let raw = if self.durable && !request.is_read() {
            Some(
                std::str::from_utf8(data)
                    .map_err(|_| Error::State("invalid service command"))?
                    .to_owned(),
            )
        } else {
            None
        };
        self.call(Action::Command(request, local, raw), Some(permit))
    }

    pub(crate) fn read_watch(
        &self,
        key: &str,
        read: crate::request::WatchRead,
        bytes: usize,
    ) -> Result<Response, Error> {
        let permit = self.mailbox.admit(key.len() + bytes)?;
        let request = Request::Watch {
            token: key.to_owned(),
            read,
        };
        self.call(Action::Command(request, false, None), Some(permit))
    }

    pub(crate) fn read_export(&self, key: &str, start: Option<usize>) -> Result<Response, Error> {
        let permit = self.mailbox.admit(key.len() + 128)?;
        let request = Request::ExportChunk {
            token: key.to_owned(),
            start,
        };
        self.call(Action::Command(request, false, None), Some(permit))
    }

    pub(crate) fn read_page(
        &self,
        key: &str,
        start: usize,
        limit: usize,
    ) -> Result<Response, Error> {
        let permit = self.mailbox.admit(key.len() + 128)?;
        let request = Request::SnapshotPage {
            token: key.to_owned(),
            start,
            limit,
        };
        self.call(Action::Command(request, false, None), Some(permit))
    }

    pub(crate) fn read_detail(
        &self,
        key: &str,
        path: String,
        start: usize,
        limit: usize,
    ) -> Result<Response, Error> {
        let permit = self.mailbox.admit(key.len() + path.len() + 128)?;
        let request = Request::SnapshotDetail {
            token: key.to_owned(),
            path,
            start,
            limit,
        };
        self.call(Action::Command(request, false, None), Some(permit))
    }

    pub fn register(
        &self,
        implementation: Implementation,
        channel: Channel,
        ephemeral: bool,
    ) -> Result<(), Error> {
        let permit = self.mailbox.admit(implementation.type_id.len())?;
        self.call(
            Action::Register(implementation, channel, ephemeral),
            Some(permit),
        )
        .map(drop)
    }

    /// Local host maintenance. Serialize with registration and Load in the
    /// host. This operation is never exposed as a management request.
    pub fn prune_tasks(&self, pinned: Vec<Implementation>) -> Result<Vec<String>, Error> {
        match self.exchange(Action::PruneTasks(pinned), None)? {
            Answer::Retired(keys) => Ok(keys),
            _ => Err(Error::State("unexpected task registry response")),
        }
    }

    pub fn wait(&self, epoch: u64, timeout: Duration) -> Result<u64, Error> {
        self.mailbox.wait(epoch, timeout)
    }

    /// A worker only gets the input and credential after the owner has
    /// confirmed this particular launch. Waiting does not occupy a command.
    pub fn take(&self, channel: Channel, timeout: Duration) -> Result<Option<Work>, Error> {
        let Some(notice) = self.mailbox.receive(channel, timeout)? else {
            return Ok(None);
        };
        match self.exchange(Action::Launch(notice), None)? {
            Answer::Work(work) => Ok(work.map(|w| *w)),
            _ => Err(Error::State("unexpected launch response")),
        }
    }

    pub fn command_exit(&self, notice: Notice, exit: CommandExit) -> Result<(), Error> {
        self.command_receipt(notice, exit.into())
    }

    pub fn command_receipt(&self, notice: Notice, receipt: CommandReceipt) -> Result<(), Error> {
        self.call(Action::Exit(notice, receipt), None).map(drop)
    }

    pub fn progress(
        &self,
        attempt: u64,
        password: JobPassword,
        progress: Progress,
    ) -> Result<Response, Error> {
        // Bound feedback separately, including untrusted event names.
        if password.expose().len() != 64 {
            return Err(Error::AttemptMismatch);
        }
        if matches!(progress, Progress::Complete { .. }) {
            // Number formatting can expand the submitted JSON. Refuse an
            // oversized value before queueing, independent of any run state.
            progress.validate()?;
        } else if serde_json::to_vec(&progress).map_or(true, |v| v.len() > MAX_PAYLOAD + 4096) {
            return Err(Error::State("invalid task feedback"));
        }
        self.call(Action::Update(attempt, password, progress), None)
    }

    pub fn cancelled(&self, attempt: u64) -> Result<bool, Error> {
        let answer = self.call(Action::Cancelled(attempt), None)?;
        Ok(answer.value == true)
    }
}

pub struct Runtime {
    endpoint: Endpoint,
    owner: Mutex<Option<JoinHandle<()>>>,
}

impl Runtime {
    pub fn start(python_slots: usize, shell_slots: usize) -> Result<Self, Error> {
        let service = Service::new(python_slots, shell_slots)?;
        Self::spawn(service, None, 0)
    }

    /// A new store must be empty. Recovery must be requested explicitly,
    /// with the same slot counts, while no other owner has the directory.
    pub fn durable(
        python_slots: usize,
        shell_slots: usize,
        directory: &Path,
        recover: bool,
    ) -> Result<Self, Error> {
        Self::durable_with_options(python_slots, shell_slots, directory, recover, None, None)
    }

    pub fn durable_with_options(
        python_slots: usize,
        shell_slots: usize,
        directory: &Path,
        recover: bool,
        checkpoint_bytes: Option<u64>,
        expected: Option<&crate::JournalPosition>,
    ) -> Result<Self, Error> {
        let size = checkpoint_bytes.unwrap_or(crate::journal::DEFAULT_CHECKPOINT_BYTES);
        Journal::validate_threshold(size)?;
        let mut service = Service::new(python_slots, shell_slots)?;
        let (mut journal, elapsed) = if recover {
            service.recover_history(directory, expected)?
        } else if expected.is_some() {
            return Err(Error::State("expected journal requires recovery"));
        } else {
            (service.create_history(directory)?, 0)
        };
        journal.set_threshold(size);
        Self::spawn(service, Some(journal), elapsed)
    }

    fn spawn(service: Service, history: Option<Journal>, elapsed: u64) -> Result<Self, Error> {
        let (tx, rx) = sync_channel(128);
        let mailbox = Arc::new(Mailbox::default());
        mailbox.publish(service.epoch(), vec![]);
        let endpoint = Endpoint {
            tx,
            mailbox: mailbox.clone(),
            durable: history.is_some(),
        };
        let owner = Builder::new()
            .name("takler-owner".into())
            .spawn(move || {
                Driver {
                    service,
                    timing: timing::Counters::default(),
                    views: views::Views::default(),
                    watches: watch::Watches::default(),
                    rx,
                    mailbox,
                    started: Instant::now(),
                    fault: None,
                    history,
                    saving: None,
                    elapsed,
                    failed: false,
                }
                .run();
            })
            .map_err(|_| Error::State("cannot start service thread"))?;
        Ok(Self {
            endpoint,
            owner: Mutex::new(Some(owner)),
        })
    }

    pub fn endpoint(&self) -> Endpoint {
        self.endpoint.clone()
    }

    /// A failed close leaves the owner available to receive final reports.
    /// The caller can halt, reconcile outstanding work and try again.
    pub fn close(&self) -> Result<(), Error> {
        self.shutdown(Action::Close)
    }

    /// Allow an explicit handoff of durable, halted external attempts.
    pub fn park(&self) -> Result<(), Error> {
        self.shutdown(Action::Park)
    }

    fn shutdown(&self, action: Action) -> Result<(), Error> {
        let mut owner = self.owner.lock().map_err(|_| CLOSED)?;
        if owner.is_none() {
            return Ok(());
        }
        self.endpoint.call(action, None)?;
        owner
            .take()
            .unwrap()
            .join()
            .map_err(|_| Error::State("service thread failed"))
    }
}

impl Drop for Runtime {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

struct Driver {
    service: Service,
    timing: timing::Counters,
    views: views::Views,
    watches: watch::Watches,
    rx: Receiver<Message>,
    mailbox: Arc<Mailbox>,
    started: Instant,
    fault: Option<String>,
    history: Option<Journal>,
    saving: Option<checkpoint::Saving>,
    elapsed: u64,
    failed: bool,
}

impl Drop for Driver {
    fn drop(&mut self) {
        self.mailbox.close();
        // Keep the directory lock until even an abandoned encoder has exited.
        if let Some(saving) = self.saving.take() {
            saving.discard();
        }
    }
}

impl Driver {
    fn now(&self) -> Moment {
        Moment {
            elapsed_ms: self
                .elapsed
                .saturating_add(self.started.elapsed().as_millis() as u64),
            utc_seconds: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs(),
        }
    }

    /// Do not publish a notice or reply if its state could not be saved.
    /// An unsuccessful save retires this owner, including queued requests.
    fn save(&mut self, now: Moment, change: Change) -> Result<(), Error> {
        if let Some(log) = &mut self.history {
            let closing = matches!(change, Change::Stop);
            self.failed = true;
            let started = Instant::now();
            self.service.save(log, now, change)?;
            self.timing.journal.add(started);
            self.failed = false;
            if !closing && self.saving.is_none() && log.due() {
                self.start_checkpoint(now)?;
            }
        }
        Ok(())
    }

    fn handle(&mut self, action: Action) -> Result<Answer, Error> {
        let now = self.now();
        let value = match action {
            Action::Command(
                Request::OpenWatch {
                    scope,
                    ttl_ms,
                    parameters,
                    max_paths,
                },
                _,
                None,
            ) => self
                .watches
                .open(&mut self.service, scope, ttl_ms, parameters, max_paths)?,
            Action::Command(Request::Watch { token, read }, _, None) => {
                return self.watches.read(&mut self.service, &token, read);
            }
            Action::Command(Request::CloseWatch { token }, _, None) => {
                json!(self.watches.close(&mut self.service, &token))
            }
            Action::Command(Request::Checkpoint {}, local, _) => {
                if !local {
                    return Err(Error::State("checkpoint requires the local owner"));
                }
                self.start_checkpoint(now)?
            }
            Action::Command(
                Request::OpenSnapshot {
                    scope,
                    ttl_ms,
                    parameters,
                },
                _,
                None,
            ) => self.views.open(
                &mut self.service,
                scope,
                ttl_ms,
                parameters,
                views::Kind::Snapshot,
            )?,
            Action::Command(
                Request::OpenExport {
                    scope,
                    ttl_ms,
                    parameters,
                },
                _,
                None,
            ) => self.views.open(
                &mut self.service,
                scope,
                ttl_ms,
                parameters,
                views::Kind::Export,
            )?,
            Action::Command(Request::ExportChunk { token, start }, _, None) => {
                let export = self.views.export(&token)?;
                if let Some(start) = start {
                    return Ok(Answer::Export(export, start));
                }
                json!({"stamp":export.stamp()})
            }
            Action::Command(Request::CancelExport { token }, _, None) => {
                json!(self.views.release(&token, views::Kind::Export))
            }
            Action::Command(
                Request::SnapshotDetail {
                    token,
                    path,
                    start,
                    limit,
                },
                _,
                None,
            ) => return Ok(Answer::Detail(self.views.page(&token)?, path, start, limit)),
            Action::Command(
                Request::SnapshotPage {
                    token,
                    start,
                    limit,
                },
                _,
                None,
            ) => {
                return Ok(Answer::Page(self.views.page(&token)?, start, limit));
            }
            Action::Command(Request::CloseSnapshot { token }, _, None) => {
                json!(self.views.release(&token, views::Kind::Snapshot))
            }
            Action::Command(Request::RunTask { path, expected }, ..) => {
                let (value, notices) = self.service.run_task(&path, &expected)?;
                if self.history.is_some() {
                    self.failed = true;
                    let grants = self.service.saved_grants(&notices)?;
                    self.save(now, Change::RunTask(path, expected, grants))?;
                }
                self.mailbox.publish(self.service.epoch(), notices);
                value
            }
            Action::Command(command, local, raw) => {
                let status = matches!(command, Request::Status {} | Request::Diagnostics { .. });
                let result = matches!(command, Request::Result { .. });
                let restart = matches!(command, Request::Restart {});
                let mut value = self.service.command(command, local, now)?;
                if let Some(raw) = raw {
                    self.save(now, Change::Command(raw, local))?;
                }
                if restart {
                    self.fault = None;
                }
                if status {
                    value["queue"] = json!(self.mailbox.backlog());
                    value["writer"] = json!(self.timing);
                    value["snapshots"] = self.views.status();
                    value["watches"] = self.watches.status(&mut self.service);
                    if let Some(log) = &self.history {
                        value["journal"] = log.status();
                        value["journal"]["pending"] = self
                            .saving
                            .as_ref()
                            .map_or(Value::Null, checkpoint::Saving::status);
                    }
                }
                if (status || result)
                    && let Some(fault) = &self.fault
                {
                    value["scheduler_error"] = json!(fault);
                }
                value
            }
            Action::PruneTasks(pinned) => {
                return Ok(Answer::Retired(self.service.prune_tasks(&pinned)));
            }
            Action::Register(implementation, channel, ephemeral) => {
                if self.history.is_some() && ephemeral {
                    return Err(Error::State(
                        "durable tasks require a stable implementation and version",
                    ));
                }
                self.service
                    .register(implementation.clone(), channel, ephemeral)?;
                self.save(now, Change::Register(implementation, channel))?;
                Value::Null
            }
            Action::Launch(notice) => {
                let work = self.service.launch(notice)?;
                self.save(
                    now,
                    Change::Launch(notice.attempt, notice.channel, work.is_some()),
                )?;
                return Ok(Answer::Work(work.map(Box::new)));
            }
            Action::Exit(notice, receipt) => {
                self.service.command_receipt(notice, receipt.clone())?;
                self.save(now, Change::Receipt(notice.attempt, receipt))?;
                Value::Null
            }
            Action::Update(id, password, message) => {
                let saved = self.history.as_ref().map(|_| message.clone());
                self.service.progress(id, &password, message)?;
                if let Some(message) = saved {
                    self.save(now, Change::Progress(id, message))?;
                }
                Value::Null
            }
            Action::Cancelled(id) => json!(self.service.cancellation_requested(id)),
            Action::RevokeReaders => {
                self.views.revoke();
                self.watches.revoke(&mut self.service);
                Value::Null
            }
            Action::Close if self.service.busy() => {
                return Err(Error::State("outstanding attempt"));
            }
            Action::Park if self.history.is_none() || !self.service.may_park() => {
                return Err(Error::State(
                    "parking requires a halted durable owner and idle executors",
                ));
            }
            Action::Park | Action::Close => {
                self.save(now, Change::Stop)?;
                Value::Null
            }
        };
        Ok(Answer::Data(Response {
            epoch: self.service.epoch(),
            value,
        }))
    }

    fn dispatch(&mut self, message: Message) -> bool {
        self.timing.queued.add(message.queued);
        let class = timing::Counters::class(&message.action);
        let started = Instant::now();
        let close = matches!(message.action, Action::Close | Action::Park);
        let result = self
            .finish_checkpoint(close)
            .and_then(|_| self.handle(message.action));
        class(&mut self.timing).add(started);
        let done = self.failed || (close && result.is_ok());
        if !self.failed {
            self.mailbox.publish(self.service.epoch(), vec![]);
        }
        // A one-place reply queue cannot block the owner on a slow client.
        let _ = message.reply.send(result);
        done
    }

    fn run(&mut self) {
        let mut minute = None;
        loop {
            if self.finish_checkpoint(false).is_err() {
                return;
            }
            self.views.expire(Instant::now());
            self.watches.expire(&mut self.service, Instant::now());
            let now = self.now();
            let due = self.service.next_due();
            if minute != Some(now.utc_seconds / 60) || due.is_some_and(|t| t <= now.elapsed_ms) {
                minute = Some(now.utc_seconds / 60);
                if let Err(e) = self.service.tick(now) {
                    if self.history.is_some() {
                        return;
                    }
                    self.fault = Some(e.to_string());
                } else if self.save(now, Change::Tick).is_err() {
                    return;
                }
                self.mailbox.publish(self.service.epoch(), vec![]);
            }
            if !self.service.pending() {
                let timeout = self
                    .service
                    .next_due()
                    .map_or(1000, |t| t.saturating_sub(now.elapsed_ms).min(1000));
                let timeout = if self.saving.is_some() {
                    timeout.min(10)
                } else {
                    timeout
                };
                match self.rx.recv_timeout(Duration::from_millis(timeout)) {
                    Ok(message) => {
                        if self.dispatch(message) {
                            return;
                        }
                    }
                    Err(RecvTimeoutError::Disconnected) => return,
                    Err(RecvTimeoutError::Timeout) => continue,
                }
            }
            // Do not let continuous arrival of commands starve the calendar
            // or run a full traversal before giving control back to callers.
            for _ in 0..16 {
                let Ok(message) = self.rx.try_recv() else {
                    break;
                };
                if self.dispatch(message) {
                    return;
                }
            }
            if self.service.pending() {
                if self.finish_checkpoint(false).is_err() {
                    return;
                }
                let started = Instant::now();
                let now = self.now();
                let notices = match self.service.advance(now) {
                    Ok(notices) => notices,
                    Err(e) => {
                        if self.history.is_some() {
                            return;
                        }
                        self.fault = Some(e.to_string());
                        vec![]
                    }
                };
                if self.history.is_some() {
                    let Ok(grants) = self.service.saved_grants(&notices) else {
                        return;
                    };
                    if self.save(now, Change::Advance(grants)).is_err() {
                        return;
                    }
                }
                self.timing.slices.add(started);
                self.mailbox.publish(self.service.epoch(), notices);
            }
        }
    }
}
