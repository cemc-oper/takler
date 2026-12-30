//! Attempt ownership and executor slots are separate from business Limits.
//! A shell command and its child can finish in either order.

use crate::Dispatch;
use std::collections::{BTreeMap, VecDeque};
use std::fs::File;
use std::io::{BufReader, Read};
use takler_core::{
    AttemptDetails, ChildCredential, ChildIdentity, ChildMessage, Engine, Error, JobPassword, Kind,
    Outcome, Report, Spec, Status, Ticket, Update,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Channel {
    Python,
    Shell,
}

impl Channel {
    fn for_task(spec: &Spec) -> Option<Self> {
        match spec.type_id {
            Kind::Shell => Some(Self::Shell),
            Kind::Task if spec.extension.is_some() => Some(Self::Python),
            _ => None,
        }
    }
}

#[derive(Debug, PartialEq, Eq, Clone, Copy, serde::Serialize, serde::Deserialize)]
pub enum Stage {
    Reserved,
    Running,
    Submitted,
    Uncertain,
    Detached,
    ChildFinished,
}

/// This internal notice conveys no permission to run or report a task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Notice {
    pub scope: takler_core::NodeKey,
    pub channel: Channel,
    pub attempt: u64,
}

#[derive(Debug, Clone)]
pub struct Grant {
    pub ticket: Ticket,
    pub generation: String,
    pub attempt_id: String,
    pub password: JobPassword,
}

#[derive(Debug)]
struct Entry {
    grant: Grant,
    channel: Channel,
    stage: Stage,
    cancelled: bool,
    /// A terminal child proof that must not reset the branch before its
    /// still-running local command has ended.
    terminal: Option<Report>,
}

#[derive(Debug, Clone, Copy, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CommandExit {
    NotStarted,
    Success,
    Unknown,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct CommandReceipt {
    pub outcome: CommandExit,
    pub code: Option<i32>,
    pub failure: Option<String>,
    pub prepare_us: u64,
    pub command_us: u64,
}

impl From<CommandExit> for CommandReceipt {
    fn from(outcome: CommandExit) -> Self {
        Self {
            outcome,
            code: None,
            failure: None,
            prepare_us: 0,
            command_us: 0,
        }
    }
}

pub struct Attempts {
    instance: String,
    entropy: BufReader<File>,
    replay: Option<VecDeque<String>>,
    free: [usize; 2],
    inflight: BTreeMap<u64, Entry>,
    staged: Vec<Notice>,
}

mod checkpoint;
pub(crate) use checkpoint::SavedAttempt;

pub(crate) fn secret(source: &mut impl Read) -> Result<String, Error> {
    let mut random = [0u8; 32];
    source
        .read_exact(&mut random)
        .map_err(|_| Error::State("no OS entropy"))?;
    Ok(random.iter().map(|b| format!("{b:02x}")).collect())
}

impl Attempts {
    pub fn new(python: usize, shell: usize) -> Result<Self, Error> {
        if python > 64 || shell > 64 {
            return Err(Error::State("executor size exceeds 64"));
        }
        let mut entropy =
            BufReader::new(File::open("/dev/urandom").map_err(|_| Error::State("no OS entropy"))?);
        Ok(Self {
            instance: secret(&mut entropy)?,
            entropy,
            replay: None,
            free: [python, shell],
            inflight: BTreeMap::new(),
            staged: Vec::new(),
        })
    }

    pub(crate) fn restore_instance(&mut self, instance: String) {
        self.instance = instance;
    }

    pub(crate) fn restore_passwords(&mut self, entries: VecDeque<String>) {
        self.replay = Some(entries);
    }

    pub(crate) fn replayed_all(&mut self) -> bool {
        self.replay
            .take()
            .is_some_and(|remaining| remaining.is_empty())
    }

    pub fn instance(&self) -> &str {
        &self.instance
    }

    /// Only publish these after the engine transaction commits.
    pub fn take_staged(&mut self) -> Vec<Notice> {
        std::mem::take(&mut self.staged)
    }

    pub fn free(&self, channel: Channel) -> usize {
        self.free[channel as usize]
    }

    pub(super) fn count(&self) -> usize {
        self.inflight.len()
    }

    pub(super) fn after(&self, id: u64) -> impl Iterator<Item = (&Ticket, Channel, Stage)> {
        use std::ops::Bound::{Excluded, Unbounded};
        self.inflight
            .range((Excluded(id), Unbounded))
            .map(|(_, e)| (&e.grant.ticket, e.channel, e.stage))
    }

    pub fn active(&self) -> impl Iterator<Item = (&Ticket, Channel, Stage)> {
        self.inflight
            .values()
            .map(|e| (&e.grant.ticket, e.channel, e.stage))
    }

    pub fn request_cancel(&mut self, attempt: u64) -> Result<(), Error> {
        let entry = self
            .inflight
            .get_mut(&attempt)
            .ok_or(Error::AttemptMismatch)?;
        if entry.stage == Stage::ChildFinished {
            return Err(Error::AttemptMismatch);
        }
        entry.cancelled = true;
        Ok(())
    }

    pub(crate) fn grant(&self, attempt: u64) -> Result<&Grant, Error> {
        self.inflight
            .get(&attempt)
            .map(|e| &e.grant)
            .ok_or(Error::AttemptMismatch)
    }

    pub(crate) fn unresolved(&self, attempt: u64, identity: &str) -> Result<&Grant, Error> {
        let entry = self.inflight.get(&attempt).ok_or(Error::AttemptMismatch)?;
        if !matches!(entry.stage, Stage::Uncertain | Stage::Detached)
            || entry.grant.attempt_id != identity
        {
            return Err(Error::AttemptMismatch);
        }
        Ok(&entry.grant)
    }

    /// Called only after halting and dropping all old executor channels.
    /// Neither the old launch notice nor the local worker slot survives.
    pub(crate) fn detached(&mut self, attempt: u64) -> Result<(), Error> {
        let entry = self
            .inflight
            .get_mut(&attempt)
            .ok_or(Error::AttemptMismatch)?;
        match (entry.channel, entry.stage) {
            (Channel::Python, Stage::Running) => self.free[Channel::Python as usize] += 1,
            (Channel::Shell, Stage::Submitted) | (_, Stage::Uncertain | Stage::Detached) => {}
            _ => return Err(Error::State("invalid detached attempt")),
        }
        entry.stage = Stage::Detached;
        Ok(())
    }

    pub(crate) fn stage_of(&self, id: u64) -> Option<Stage> {
        self.inflight.get(&id).map(|entry| entry.stage)
    }

    pub(crate) fn path(&self, id: u64) -> Result<&str, Error> {
        self.inflight
            .get(&id)
            .map(|entry| entry.grant.ticket.path.as_str())
            .ok_or(Error::AttemptMismatch)
    }

    pub fn cancelled(&self, attempt: u64) -> bool {
        self.inflight.get(&attempt).is_none_or(|e| e.cancelled)
    }

    /// The worker must obtain this single-use grant immediately before
    /// invoking user code or spawning a command. An unstarted pause is
    /// reversible. An unstarted cancellation has a definite terminal result.
    pub fn launch(&mut self, engine: &mut Engine, notice: Notice) -> Result<Option<Grant>, Error> {
        let entry = self
            .inflight
            .get_mut(&notice.attempt)
            .ok_or(Error::AttemptMismatch)?;
        if entry.stage != Stage::Reserved
            || entry.channel != notice.channel
            || notice.scope != engine.bunch_key()
        {
            return Err(Error::AttemptMismatch);
        }
        let t = &entry.grant.ticket;
        let node = engine.node(&t.path)?;
        if node.generation() != t.generation
            || node.execution().attempt != Some(t.attempt)
            || node
                .execution()
                .details
                .as_ref()
                .and_then(|d| d.attempt_id.as_ref())
                != Some(&entry.grant.attempt_id)
            || node.status() != Status::Submitted
        {
            return Err(Error::AttemptMismatch);
        }
        let mut next = Some(node);
        let mut blocked = false;
        while let Some(n) = next {
            // A newly satisfied completion expression must not allow a
            // reserved descendant to escape to its executor. Fail closed
            // on an evaluation error and let the next pass report it.
            blocked |= n.suspended()
                || (n.attributes().complete_trigger.is_some()
                    && engine.evaluate_trigger(n.path(), true).unwrap_or(true));
            next = engine.parent(n.path())?;
        }
        if entry.cancelled || blocked || !engine.can_start(t) {
            if entry.cancelled {
                engine.report(
                    &t.path,
                    t.attempt,
                    Report::Abort {
                        reason: "cancelled before start".into(),
                    },
                )?;
            } else {
                engine.withdraw_reservation(t)?;
            }
            self.free[entry.channel as usize] += 1;
            self.inflight.remove(&notice.attempt);
            return Ok(None);
        }
        if entry.channel == Channel::Python {
            engine.report(
                &t.path,
                t.attempt,
                Report::Init {
                    task_id: entry.grant.attempt_id.clone(),
                },
            )?;
        }
        entry.stage = Stage::Running;
        Ok(Some(entry.grant.clone()))
    }

    pub(crate) fn verify_report(
        &self,
        engine: &Engine,
        id: u64,
        password: &JobPassword,
    ) -> Result<(), Error> {
        let entry = self.inflight.get(&id).ok_or(Error::AttemptMismatch)?;
        engine.validate_child(entry.identity(engine, password)?)
    }

    /// Authenticating a child never grants command or control authority.
    pub fn report(
        &mut self,
        engine: &mut Engine,
        id: u64,
        password: &JobPassword,
        report: Report,
    ) -> Result<(), Error> {
        let entry = self.inflight.get_mut(&id).ok_or(Error::AttemptMismatch)?;
        let terminal = !matches!(report, Report::Init { .. });
        if terminal && entry.channel == Channel::Shell && entry.stage == Stage::Running {
            // A terminal report may trigger a repeat on any ancestor.
            // Retain the business claim in these branches until the command
            // exits. An accepted child result takes precedence over that exit.
            let mut at = Some(engine.node(&entry.grant.ticket.path)?);
            while let Some(n) = at {
                let spec = n.attributes();
                if spec.repeat.is_some()
                    || (spec.max_tries > 1 && matches!(report, Report::Abort { .. }))
                    || (!n.kind().is_task() && spec.complete_trigger.is_some())
                {
                    engine.validate_child(entry.identity(engine, password)?)?;
                    entry.terminal = Some(report);
                    entry.stage = Stage::ChildFinished;
                    return Ok(());
                }
                at = engine.parent(n.path())?;
            }
        }
        engine.apply_child(
            entry.identity(engine, password)?,
            ChildMessage::Report { report, when: None },
        )?;
        if terminal {
            if entry.channel == Channel::Shell && entry.stage == Stage::Running {
                // The process still occupies a local slot. Its eventual exit
                // cannot overwrite this child's result or release a second Limit.
                entry.stage = Stage::ChildFinished;
            } else {
                if entry.channel == Channel::Python && entry.stage == Stage::Running {
                    self.free[Channel::Python as usize] += 1;
                }
                self.inflight.remove(&id);
            }
        } else if entry.stage == Stage::Uncertain && entry.channel == Channel::Shell {
            entry.stage = Stage::Submitted;
        }
        Ok(())
    }

    pub fn update(
        &self,
        engine: &mut Engine,
        id: u64,
        password: &JobPassword,
        update: Update<'_>,
    ) -> Result<(), Error> {
        let entry = self.inflight.get(&id).ok_or(Error::AttemptMismatch)?;
        let identity = entry.identity(engine, password)?;
        let target = identity.task;
        engine.apply_child(
            identity,
            ChildMessage::Attribute {
                target,
                value: update,
            },
        )
    }

    /// The local slot belongs to the command until it exits. Only a proven
    /// pre-spawn error may release the business Limit without a child result.
    pub fn command_exit(
        &mut self,
        engine: &mut Engine,
        notice: Notice,
        exit: CommandExit,
    ) -> Result<(), Error> {
        if notice.scope != engine.bunch_key() || notice.channel != Channel::Shell {
            return Err(Error::AttemptMismatch);
        }
        let id = notice.attempt;
        let entry = self.inflight.get_mut(&id).ok_or(Error::AttemptMismatch)?;
        if entry.channel != Channel::Shell
            || !matches!(entry.stage, Stage::Running | Stage::ChildFinished)
        {
            return Err(Error::AttemptMismatch);
        }
        if entry.stage == Stage::ChildFinished {
            if let Some(report) = entry.terminal.take() {
                engine.report(&entry.grant.ticket.path, id, report)?;
            }
            self.inflight.remove(&id);
        } else {
            let t = &entry.grant.ticket;
            match exit {
                CommandExit::Success => entry.stage = Stage::Submitted,
                CommandExit::NotStarted
                    if engine.submission_failure(t, false, "command not started".into())? =>
                {
                    self.inflight.remove(&id);
                }
                CommandExit::Unknown
                    if engine.submission_failure(
                        t,
                        true,
                        "submission outcome unknown".into(),
                    )? =>
                {
                    entry.stage = Stage::Uncertain;
                }
                // An earlier Init already proves the handoff.
                _ => entry.stage = Stage::Submitted,
            }
        }
        self.free[Channel::Shell as usize] += 1;
        Ok(())
    }
}

impl Entry {
    fn identity<'a>(
        &'a self,
        engine: &Engine,
        password: &'a JobPassword,
    ) -> Result<ChildIdentity<'a>, Error> {
        if matches!(self.stage, Stage::Reserved | Stage::ChildFinished) {
            return Err(Error::AttemptMismatch);
        }
        Ok(ChildIdentity {
            task: engine.key(&self.grant.ticket.path)?,
            generation: &self.grant.generation,
            attempt_id: &self.grant.attempt_id,
            credential: ChildCredential::Password(password),
        })
    }
}

impl Dispatch for Attempts {
    fn available(&self, task: &Spec) -> bool {
        Channel::for_task(task).is_none_or(|lane| self.free(lane) > 0)
    }

    fn stage(&mut self, engine: &mut Engine, ticket: Ticket) -> Result<(), Error> {
        let spec = engine.node(&ticket.path)?.attributes();
        let Some(channel) = Channel::for_task(spec) else {
            engine.authorize(&ticket)?;
            return engine.settle(&ticket, Outcome::Inline("inline".into()));
        };
        let result = (|| {
            if self.free(channel) == 0 {
                return Err(Error::State("executor full"));
            }
            let generation = format!("{}-{}", self.instance, ticket.generation);
            let attempt_id = format!("{}-{}", self.instance, ticket.attempt);
            let password = JobPassword::new(match &mut self.replay {
                None => secret(&mut self.entropy)?,
                Some(entries) => entries
                    .pop_front()
                    .ok_or(Error::State("extra grant during replay"))?,
            });
            engine.prepare_identity(
                &ticket,
                &generation,
                AttemptDetails {
                    attempt_id: Some(attempt_id.clone()),
                    password: Some(password.clone()),
                    ..Default::default()
                },
            )?;
            Ok((generation, attempt_id, password))
        })();
        let (generation, attempt_id, password) = match result {
            Ok(v) => v,
            Err(e) => {
                engine.cancel_preparation(&ticket)?;
                return Err(e);
            }
        };
        engine.authorize(&ticket)?;
        engine.settle(&ticket, Outcome::Submitted)?;
        self.free[channel as usize] -= 1;
        self.staged.push(Notice {
            scope: engine.bunch_key(),
            channel,
            attempt: ticket.attempt,
        });
        self.inflight.insert(
            ticket.attempt,
            Entry {
                grant: Grant {
                    ticket,
                    generation,
                    attempt_id,
                    password,
                },
                channel,
                stage: Stage::Reserved,
                cancelled: false,
                terminal: None,
            },
        );
        Ok(())
    }
}
