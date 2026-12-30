//! A replayed attempt owns the original credential in the private tree.
//! Never send a notice or contact an executor during reconstruction.
use super::{Attempts, Channel, Entry, Grant, Stage};
use crate::service::history::valid_id;
use serde::{Deserialize, Serialize};
use takler_core::{ChildCredential, ChildIdentity, Engine, Error, Report, Status};

const INVALID: Error = Error::State("inconsistent checkpoint attempt");

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SavedAttempt {
    path: String,
    attempt: u64,
    channel: Channel,
    stage: Stage,
    cancelled: bool,
    terminal: Option<Report>,
}

impl Attempts {
    pub(crate) fn checkpoint(&self) -> Result<Vec<SavedAttempt>, Error> {
        if self.replay.is_some() || !self.staged.is_empty() {
            return Err(INVALID);
        }
        Ok(self
            .inflight
            .iter()
            .map(|(&attempt, entry)| SavedAttempt {
                path: entry.grant.ticket.path.clone(),
                attempt,
                channel: entry.channel,
                stage: entry.stage,
                cancelled: entry.cancelled,
                terminal: entry.terminal.clone(),
            })
            .collect())
    }

    /// Start with the configured slot totals and debit only the attempts
    /// still occupying a worker at the cut. Protection later detaches them.
    pub(crate) fn restore(
        &mut self,
        engine: &Engine,
        items: Vec<SavedAttempt>,
    ) -> Result<(), Error> {
        if !self.inflight.is_empty() {
            return Err(INVALID);
        }
        for SavedAttempt {
            path,
            attempt,
            channel,
            stage,
            cancelled,
            terminal,
        } in items
        {
            let node = engine.node(&path)?;
            let ticket = engine.bound_ticket(&path, attempt)?;
            let generation = format!("{}-{}", self.instance, ticket.generation);
            let attempt_id = format!("{}-{}", self.instance, attempt);
            let details = node.execution().details.as_ref().ok_or(INVALID)?;
            let password = details.password.as_ref().ok_or(INVALID)?.clone();
            if !valid_id(password.expose())
                || details.attempt_id.as_ref() != Some(&attempt_id)
                || Channel::for_task(node.attributes()) != Some(channel)
                || (channel == Channel::Python
                    && !matches!(stage, Stage::Reserved | Stage::Running | Stage::Detached))
                || (stage == Stage::Reserved && node.status() != Status::Submitted)
                || (terminal.is_some() && stage != Stage::ChildFinished)
                || matches!(terminal, Some(Report::Init { .. }))
            {
                return Err(INVALID);
            }
            if stage == Stage::ChildFinished && terminal.is_none() {
                if !node.execution().ended
                    || !matches!(node.status(), Status::Complete | Status::Aborted)
                {
                    return Err(INVALID);
                }
            } else {
                engine.validate_child(ChildIdentity {
                    task: engine.key(&path)?,
                    generation: &generation,
                    attempt_id: &attempt_id,
                    credential: ChildCredential::Password(&password),
                })?;
            }
            if matches!(
                stage,
                Stage::Reserved | Stage::Running | Stage::ChildFinished
            ) {
                let free = &mut self.free[channel as usize];
                *free = free.checked_sub(1).ok_or(INVALID)?;
            }
            let entry = Entry {
                grant: Grant {
                    ticket,
                    generation,
                    attempt_id,
                    password,
                },
                channel,
                stage,
                cancelled,
                terminal,
            };
            if self.inflight.insert(attempt, entry).is_some() {
                return Err(INVALID);
            }
        }
        for node in engine.nodes() {
            if node.kind().is_task() && matches!(node.status(), Status::Active | Status::Submitted)
            {
                let id = node.execution().attempt.ok_or(INVALID)?;
                if self.path(id)? != node.path() {
                    return Err(INVALID);
                }
            }
        }
        Ok(())
    }
}
