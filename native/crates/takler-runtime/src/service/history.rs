//! A same-build, ordered replay of accepted mutations. History contains
//! attempt credentials, never Python objects, templates or executable code.
//! Replaying a launch changes the reconstructed state but discards its work.
use super::{Service, checkpoint::Image};
use crate::{
    Channel, CommandReceipt, Implementation, Moment, Notice, Progress, Request, journal::Journal,
};
use serde::{Deserialize, Serialize};
use std::path::Path;
use takler_core::Error;

const INVALID: Error = Error::State("inconsistent recovery history");

/// An attempt's public identity alone cannot authenticate a late child.
/// Persist the original credential before a worker can acquire permission.
#[derive(Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct SavedGrant {
    channel: Channel,
    attempt: u64,
    path: String,
    generation: u64,
    try_no: u64,
    password: String,
}

#[derive(Serialize, Deserialize)]
pub(crate) enum Change {
    Command(String, bool),
    RunTask(String, crate::Handle, Vec<SavedGrant>),
    Register(Implementation, Channel),
    Tick,
    Advance(Vec<SavedGrant>),
    Launch(u64, Channel, bool),
    Receipt(u64, CommandReceipt),
    Progress(u64, Progress),
    Recover,
    Stop,
}

impl Change {
    // A check may finish inline work but can never grant a worker permission.
    fn is_scan(&self) -> bool {
        matches!(self, Self::Tick) || matches!(self, Self::Advance(grants) if grants.is_empty())
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    now: Moment,
    epoch: u64,
    revision: u64,
    observation: u64,
    visits: u64,
    change: Change,
}

fn bytes(value: &impl Serialize) -> Result<Vec<u8>, Error> {
    serde_json::to_vec(value).map_err(|_| INVALID)
}

impl Service {
    pub(crate) fn create_history(&mut self, path: &Path) -> Result<Journal, Error> {
        // Even the empty starting state uses the same private decoder as
        // later checkpoints. In particular no local catalog can slip in.
        let initial = self.checkpoint(Moment::default())?.image(0, 0)?;
        let mut log = Journal::create(path, self.attempts.instance())?;
        log.append(&bytes(&initial)?)?;
        Ok(log)
    }

    pub(crate) fn recover_history(
        &mut self,
        path: &Path,
        expected: Option<&crate::JournalPosition>,
    ) -> Result<(Journal, u64), Error> {
        let mut log = Journal::open(path, expected, |body| {
            serde_json::from_slice::<Record>(body).is_ok_and(|r| r.change.is_scan())
        })?;
        let mut first = true;
        let mut last = Moment::default();
        let (generation, through) = log.checkpoint_id();
        log.read(|line| {
            if first {
                let image: Image = serde_json::from_slice(line).map_err(|_| {
                    Error::State("recovery requires the original checkpoint format")
                })?;
                (*self, last) = image.rebuild(self.slots, generation, through)?;
                first = false;
                return Ok(());
            }
            let entry: Record = serde_json::from_slice(line).map_err(|_| INVALID)?;
            if entry.now.elapsed_ms < last.elapsed_ms {
                return Err(INVALID);
            }
            last = entry.now;
            self.apply_record(entry)?;
            Ok(())
        })?;
        if first || log.instance() != self.attempts.instance() {
            return Err(INVALID);
        }
        // Replayed turns precede this owner's measurement interval.
        for run in self.runs.values_mut() {
            run.scheduling = Default::default();
        }
        self.protect_recovery()?;
        self.save(&mut log, last, Change::Recover)?;
        // Relative delays retain elapsed service time. The next explicit
        // restart reads real UTC for calendar rules.
        Ok((log, last.elapsed_ms))
    }

    pub(crate) fn saved_grants(&self, items: &[Notice]) -> Result<Vec<SavedGrant>, Error> {
        items
            .iter()
            .map(|notice| {
                let g = self.attempts.grant(notice.attempt)?;
                Ok(SavedGrant {
                    channel: notice.channel,
                    attempt: notice.attempt,
                    path: g.ticket.path.clone(),
                    generation: g.ticket.generation,
                    try_no: g.ticket.try_no,
                    password: g.password.expose().to_owned(),
                })
            })
            .collect()
    }

    pub(crate) fn save(&self, log: &mut Journal, now: Moment, change: Change) -> Result<(), Error> {
        // Background checks can overlap a worker that has already received
        // its permission. Never use this path for commands or new grants.
        let scan = change.is_scan();
        let record = bytes(&Record {
            now,
            epoch: self.epoch,
            revision: self.engine.revision(),
            observation: self.observation,
            visits: self.metrics.visits,
            change,
        })?;
        if scan {
            log.append_scan(&record)
        } else {
            log.append(&record)
        }
    }

    /// Restore original credentials while rechecking the scheduling decision.
    /// A reconstructed reservation must never be sent to an executor.
    fn replay_grants(
        &mut self,
        grants: Vec<SavedGrant>,
        reserve: impl FnOnce(&mut Self) -> Result<Vec<Notice>, Error>,
    ) -> Result<(), Error> {
        if grants.iter().any(|g| !valid_id(&g.password)) {
            return Err(INVALID);
        }
        self.attempts
            .restore_passwords(grants.iter().map(|g| g.password.clone()).collect());
        let notices = reserve(self)?;
        if !self.attempts.replayed_all() || self.saved_grants(&notices)? != grants {
            return Err(INVALID);
        }
        Ok(())
    }

    fn apply_record(&mut self, record: Record) -> Result<(), Error> {
        let now = record.now;
        let scope = self.engine.bunch_key();
        match record.change {
            Change::Command(raw, local) => {
                let command: Request = serde_json::from_str(&raw).map_err(|_| INVALID)?;
                if command.is_read() {
                    return Err(INVALID);
                }
                self.command(command, local, now)?;
            }
            Change::Register(implementation, channel) => {
                self.register(implementation, channel, false)?
            }
            Change::Tick => self.tick(now)?,
            Change::RunTask(path, expected, grants) => {
                self.replay_grants(grants, |s| Ok(s.run_task(&path, &expected)?.1))?;
            }
            Change::Advance(grants) => {
                if !self.pending() {
                    return Err(INVALID);
                }
                self.replay_grants(grants, |s| s.advance(now))?;
            }
            Change::Launch(attempt, channel, released) => {
                if self
                    .launch(Notice {
                        scope,
                        channel,
                        attempt,
                    })?
                    .is_some()
                    != released
                {
                    return Err(INVALID);
                }
            }
            Change::Receipt(attempt, receipt) => self.command_receipt(
                Notice {
                    scope,
                    channel: Channel::Shell,
                    attempt,
                },
                receipt,
            )?,
            Change::Progress(attempt, progress) => {
                let password = self.attempts.grant(attempt)?.password.clone();
                self.progress(attempt, &password, progress)?;
            }
            Change::Recover => self.protect_recovery()?,
            Change::Stop => {}
        }
        if (
            self.epoch,
            self.engine.revision(),
            self.observation,
            self.metrics.visits,
        ) != (
            record.epoch,
            record.revision,
            record.observation,
            record.visits,
        ) {
            return Err(INVALID);
        }
        Ok(())
    }
}

pub(crate) fn valid_id(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|b| b.is_ascii_hexdigit())
}
