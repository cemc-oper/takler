use crate::{Engine, Error, Execution, Kind, Report, Status};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Ticket {
    pub path: String,
    pub generation: u64,
    pub attempt: u64,
    pub try_no: u64,
}

#[derive(Debug)]
pub enum Slice {
    Yield,
    Done,
    Submit(Ticket),
}

#[derive(Debug)]
pub enum Outcome {
    Submitted,
    NotStarted(String),
    Unknown(String),
    Inline(String),
}

/// One per deque entry in the Python scheduler. Only stable identities
/// survive a yield, never a borrowed node or a dense arena index.
#[derive(Debug)]
pub struct Cursor {
    instance: u64,
    root: Option<crate::NodeKey>,
    last: Option<crate::NodeKey>,
    next: Option<crate::NodeKey>,
    count_root: bool,
}

#[derive(Debug)]
pub struct Progress {
    pub visited: usize,
    pub action: Slice,
}

impl Engine {
    fn make_cursor(&self, flow: Option<&str>, count_root: bool) -> Result<Cursor, Error> {
        let root = flow.map(|path| self.id(path)).transpose()?;
        if root.is_some_and(|i| self.nodes[i].kind() != Kind::Flow) {
            return Err(Error::State("expected flow"));
        }
        let end = root.map_or(self.nodes.len(), |id| self.nodes[id].end);
        Ok(Cursor {
            instance: self.instance,
            root: root.map(|id| self.key_at(id)),
            last: end.checked_sub(1).map(|id| self.key_at(id)),
            next: (end > 0).then(|| self.key_at(root.unwrap_or(0))),
            count_root,
        })
    }

    /// Python checks the flow itself before charging the child budget.
    pub fn flow_cursor(&self, flow: &str) -> Result<Cursor, Error> {
        self.make_cursor(Some(flow), false)
    }

    pub fn start_round(&mut self, flow: Option<&str>) -> Result<(), Error> {
        if self.pending.is_some() || self.round.is_some() {
            return Err(Error::State("scan already in progress"));
        }
        self.round = Some(self.make_cursor(flow, true)?);
        Ok(())
    }

    pub fn next_action(&mut self, budget: usize) -> Result<Slice, Error> {
        self.require_slice(budget)?;
        let Some(mut cursor) = self.round.take() else {
            return Ok(Slice::Done);
        };
        let progress = self.visit(&mut cursor, budget)?;
        if !matches!(progress.action, Slice::Done) {
            self.round = Some(cursor);
        }
        Ok(progress.action)
    }

    fn require_slice(&self, budget: usize) -> Result<(), Error> {
        if self.pending.is_some() {
            return Err(Error::State("pending submission"));
        }
        if budget == 0 {
            return Err(Error::State("empty budget"));
        }
        Ok(())
    }

    /// Stop on budget exhaustion or the first external action. The host may
    /// interleave commands and resume this cursor after a different flow.
    pub fn visit(&mut self, cursor: &mut Cursor, budget: usize) -> Result<Progress, Error> {
        self.require_slice(budget)?;
        if cursor.instance != self.instance {
            return Err(Error::State("foreign cursor"));
        }
        let done = Progress {
            visited: 0,
            action: Slice::Done,
        };
        let Some(next) = cursor.next.take() else {
            return Ok(done);
        };
        let Ok(mut id) = self.slot(next) else {
            return Ok(done);
        };
        let end = if let Some(key) = cursor.root {
            let Ok(root) = self.slot(key) else {
                return Ok(done);
            };
            if self.nodes[id].flow != root || !self.started(root) {
                return Ok(done);
            }
            self.nodes[root].end
        } else {
            let Some(last) = cursor.last.and_then(|key| self.slot(key).ok()) else {
                return Ok(done);
            };
            last + 1
        };
        let mut visited = 0;
        let mut action = Slice::Done;
        while id < end && self.service.running() {
            if visited == budget {
                action = Slice::Yield;
                break;
            }
            let current = id;
            if cursor.count_root || self.nodes[id].kind() != Kind::Flow {
                visited += 1;
            }
            let decision = self.admission(id)?;
            id = if matches!(decision, crate::Decision::Skip | crate::Decision::Complete) {
                self.nodes[id].end
            } else {
                id + 1
            };
            if decision == crate::Decision::Submit {
                let node = &self.nodes[current];
                self.last_attempt = self
                    .last_attempt
                    .checked_add(1)
                    .ok_or(Error::State("attempt numbers exhausted"))?;
                let ticket = Ticket {
                    path: node.path.clone(),
                    generation: node.generation,
                    attempt: self.last_attempt,
                    try_no: node
                        .runtime
                        .execution
                        .try_no
                        .checked_add(1)
                        .ok_or(Error::State("try count exhausted"))?,
                };
                self.pending = Some((current, ticket.clone(), false));
                action = Slice::Submit(ticket);
                break;
            }
        }
        if id < end && !matches!(action, Slice::Done) {
            cursor.next = Some(self.key_at(id));
        }
        Ok(Progress { visited, action })
    }

    /// Recheck mutable conditions immediately after before_run. A rejected
    /// ticket consumes its number but leaves no task identity or reservation.
    pub fn authorize(&mut self, ticket: &Ticket) -> Result<(), Error> {
        let Some((id, expected, false)) = &self.pending else {
            return Err(Error::AttemptMismatch);
        };
        if expected != ticket {
            return Err(Error::AttemptMismatch);
        }
        if !self.service.running()
            || !self.capacity_available(*id)
            || self.nodes[*id].runtime.status != Status::Queued
        {
            self.pending = None;
            return Err(Error::State("start blocked"));
        }
        self.pending.as_mut().unwrap().2 = true;
        Ok(())
    }

    pub fn cancel_preparation(&mut self, ticket: &Ticket) -> Result<(), Error> {
        if !matches!(&self.pending,Some((_,t,false)) if t==ticket) {
            return Err(Error::AttemptMismatch);
        }
        self.pending = None;
        Ok(())
    }

    pub fn settle(&mut self, ticket: &Ticket, outcome: Outcome) -> Result<(), Error> {
        let Some((id, expected, true)) = &self.pending else {
            return Err(Error::AttemptMismatch);
        };
        if ticket != expected {
            return Err(Error::AttemptMismatch);
        }
        let id = *id;
        self.pending = None;
        let mut execution = Execution {
            try_no: ticket.try_no,
            attempt: Some(ticket.attempt),
            ..Default::default()
        };
        let status = match &outcome {
            Outcome::NotStarted(reason) => {
                execution.reason = Some(reason.clone());
                Status::Aborted
            }
            Outcome::Unknown(reason) => {
                execution.unknown = Some(reason.clone());
                Status::Submitted
            }
            _ => Status::Submitted,
        };
        execution.submitted = status == Status::Submitted;
        self.nodes[id].runtime.execution = execution;
        self.mark(id, crate::Fields::ATTEMPT);
        self.transition(id, status);
        if let Outcome::Inline(task_id) = outcome {
            self.report(&ticket.path, ticket.attempt, Report::Init { task_id })?;
            self.report(&ticket.path, ticket.attempt, Report::Complete)?;
        }
        Ok(())
    }

    fn waiting(&self, ticket: &Ticket) -> bool {
        self.node(&ticket.path).is_ok_and(|n| {
            n.generation == ticket.generation
                && n.runtime.execution.attempt == Some(ticket.attempt)
                && n.runtime.execution.try_no == ticket.try_no
                && n.runtime.status == Status::Submitted
                && n.runtime.execution.unknown.is_none()
        })
    }

    pub fn can_start(&self, ticket: &Ticket) -> bool {
        self.service.running() && self.waiting(ticket)
    }

    /// A delayed pre-start rejection or ambiguous external submission.
    /// An init report already proves a successful handoff.
    pub fn submission_failure(
        &mut self,
        ticket: &Ticket,
        uncertain: bool,
        reason: String,
    ) -> Result<bool, Error> {
        if !self.waiting(ticket) {
            return Ok(false);
        }
        if uncertain {
            let id = self.id(&ticket.path)?;
            self.nodes[id].runtime.execution.unknown = Some(reason);
            self.mark(id, crate::Fields::SUMMARY | crate::Fields::RUNTIME);
        } else {
            self.report(&ticket.path, ticket.attempt, Report::Abort { reason })?;
        }
        Ok(true)
    }
}
