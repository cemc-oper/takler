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

impl Engine {
    pub fn set_capacity(&mut self, path: &str, name: &str, value: u32) -> Result<(), Error> {
        let id = self.id(path)?;
        let node = &mut self.nodes[id];
        let limit = node
            .runtime
            .limits
            .get_mut(name)
            .ok_or_else(|| Error::NotFound(name.into()))?;
        if limit.used > value {
            return Err(Error::State("capacity below current occupancy"));
        }
        if limit.capacity == value {
            return Ok(());
        }
        limit.capacity = value;
        node.spec
            .limits
            .iter_mut()
            .find(|l| l.name == name)
            .expect("bound capacity")
            .limit = value;
        self.mark(id, crate::Fields::DEFINITION | crate::Fields::RUNTIME);
        Ok(())
    }

    pub fn start_round(&mut self, flow: Option<&str>) -> Result<(), Error> {
        if self.pending.is_some() || self.round.is_some() {
            return Err(Error::State("scan already in progress"));
        }
        self.round = Some(match flow {
            None => 0..self.nodes.len(),
            Some(path) => {
                let id = self.id(path)?;
                if self.nodes[id].kind() != Kind::Flow {
                    return Err(Error::State("expected flow"));
                }
                id..self.nodes[id].end
            }
        });
        Ok(())
    }

    /// Stop at the first external action. Never hold a borrow across a host hook.
    pub fn next_action(&mut self, budget: usize) -> Result<Slice, Error> {
        if self.pending.is_some() {
            return Err(Error::State("pending submission"));
        }
        if budget == 0 {
            return Err(Error::State("empty budget"));
        }
        for _ in 0..budget {
            let Some(id) = self.round.as_mut().and_then(Iterator::next) else {
                self.round = None;
                return Ok(Slice::Done);
            };
            let action = self.admission(id).inspect_err(|_| self.round = None)?;
            if matches!(action, crate::Decision::Skip | crate::Decision::Complete) {
                self.round.as_mut().unwrap().start = self.nodes[id].end;
                continue;
            }
            if action == crate::Decision::Submit {
                let node = &self.nodes[id];
                self.last_attempt += 1;
                let ticket = Ticket {
                    path: node.path.clone(),
                    generation: node.generation,
                    attempt: self.last_attempt,
                    try_no: node.runtime.execution.try_no + 1,
                };
                self.pending = Some((id, ticket.clone(), false));
                return Ok(Slice::Submit(ticket));
            }
        }
        Ok(Slice::Yield)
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
