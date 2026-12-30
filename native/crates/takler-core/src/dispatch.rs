use crate::{Engine, Error, Execution, Kind, Report, Status};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Ticket {
    instance: u64,
    pub path: String,
    pub generation: u64,
    pub attempt: u64,
    pub try_no: u64,
}

#[derive(Debug)]
pub(super) struct Pending {
    pub id: usize,
    pub ticket: Ticket,
    pub authorized: bool,
    require_begin: bool,
    status: Status,
    pub(super) prior: Option<Box<Execution>>,
    prior_generation: Option<String>,
    prior_task_generation: Option<String>,
    generated: Option<std::collections::BTreeMap<&'static str, crate::Value>>,
}

/// Held only until the synchronous host callback returns. It carries no
/// authority to submit, complete or modify a newer attempt.
pub struct HostSettlement(Pending);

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

/// Position of a yielded flow pass. Even a cursor exhausted on the last
/// ticket must be resumed once for the host to observe the end of its pass.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FlowPosition {
    generation: u64,
    next: Option<String>,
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

    pub fn flow_position(&self, flow: &str, cursor: &Cursor) -> Result<FlowPosition, Error> {
        let key = self.key(flow)?;
        if cursor.instance != self.instance || cursor.root != Some(key) || cursor.count_root {
            return Err(Error::State("foreign flow cursor"));
        }
        let next = cursor
            .next
            .map(|key| self.lookup(key).map(|n| n.path().to_owned()))
            .transpose()?;
        Ok(FlowPosition {
            generation: key.generation,
            next,
        })
    }

    pub fn resume_flow(&self, flow: &str, position: FlowPosition) -> Result<Cursor, Error> {
        let mut cursor = self.flow_cursor(flow)?;
        let id = self.id(flow)?;
        let next = position.next.map(|path| self.id(&path)).transpose()?;
        if self.nodes[id].generation != position.generation
            || next.is_some_and(|n| self.nodes[n].flow != id)
        {
            return Err(Error::State("foreign flow position"));
        }
        cursor.next = next.map(|n| self.key_at(n));
        Ok(cursor)
    }

    /// Derive a fresh process-local ticket for an existing, bound attempt.
    /// This does not grant dispatch authority or change its execution state.
    pub fn bound_ticket(&self, path: &str, attempt: u64) -> Result<Ticket, Error> {
        let node = self.node(path)?;
        let execution = node.execution();
        if !node.kind().is_task()
            || execution.attempt != Some(attempt)
            || execution.try_no == 0
            || execution.details.is_none()
        {
            return Err(Error::AttemptMismatch);
        }
        Ok(Ticket {
            instance: self.instance,
            path: path.into(),
            generation: node.generation,
            attempt,
            try_no: execution.try_no,
        })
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
        self.visit_hosted(cursor, budget, |_| false)
            .map(|(progress, _)| progress)
    }

    /// Stop before a trusted custom resolver. Its subtree is traversed by
    /// that resolver exactly once, and never speculatively by the engine.
    pub fn visit_hosted(
        &mut self,
        cursor: &mut Cursor,
        budget: usize,
        delegated: impl Fn(crate::NodeKey) -> bool,
    ) -> Result<(Progress, Option<crate::NodeKey>), Error> {
        self.visit_available(cursor, budget, delegated, true)
    }

    /// Return the key of a ready shell task to the host without allocating a
    /// ticket if the shared command queue is full. A delegated node always
    /// wins, even when that node also happens to be a shell task.
    pub fn visit_available(
        &mut self,
        cursor: &mut Cursor,
        budget: usize,
        delegated: impl Fn(crate::NodeKey) -> bool,
        shell_available: bool,
    ) -> Result<(Progress, Option<crate::NodeKey>), Error> {
        self.visit_with_capacity(cursor, budget, delegated, |spec| {
            shell_available || spec.type_id != Kind::Shell
        })
    }

    /// Consult the host's local capacity only after normal admission. A
    /// saturated executor yields the ready key and advances the cursor without
    /// spending an attempt number or holding a resource. The host must arrange
    /// a fresh check when capacity returns. Never block or run a task here.
    pub fn visit_with_capacity(
        &mut self,
        cursor: &mut Cursor,
        budget: usize,
        delegated: impl Fn(crate::NodeKey) -> bool,
        available: impl Fn(&crate::Spec) -> bool,
    ) -> Result<(Progress, Option<crate::NodeKey>), Error> {
        self.require_slice(budget)?;
        if cursor.instance != self.instance {
            return Err(Error::State("foreign cursor"));
        }
        let done = Progress {
            visited: 0,
            action: Slice::Done,
        };
        let Some(next) = cursor.next.take() else {
            return Ok((done, None));
        };
        let Ok(mut id) = self.slot(next) else {
            return Ok((done, None));
        };
        let end = if let Some(key) = cursor.root {
            let Ok(root) = self.slot(key) else {
                return Ok((done, None));
            };
            if self.nodes[id].flow != root || !self.started(root) {
                return Ok((done, None));
            }
            self.nodes[root].end
        } else {
            let Some(last) = cursor.last.and_then(|key| self.slot(key).ok()) else {
                return Ok((done, None));
            };
            last + 1
        };
        if cursor.root.is_some()
            && let Some(blocked) = self.blocked_ancestor(id, &delegated)?
        {
            id = self.nodes[blocked].end;
        }
        let mut visited = 0;
        let mut action = Slice::Done;
        let mut host = None;
        while id < end && self.service.running() {
            if visited == budget {
                action = Slice::Yield;
                break;
            }
            let current = id;
            if cursor.count_root || self.nodes[id].kind() != Kind::Flow {
                visited += 1;
            }
            if delegated(self.key_at(id)) {
                host = Some(self.key_at(id));
                action = Slice::Yield;
                id = self.nodes[id].end;
                break;
            }
            let decision = self.admission(id)?;
            id = if matches!(decision, crate::Decision::Skip | crate::Decision::Complete) {
                self.nodes[id].end
            } else {
                id + 1
            };
            if decision == crate::Decision::Submit {
                if !available(&self.nodes[current].spec) {
                    host = Some(self.key_at(current));
                    action = Slice::Yield;
                } else {
                    action = Slice::Submit(self.prepare_run(self.key_at(current), false)?);
                }
                break;
            }
        }
        // The trace protocol records one yield per consumed scheduling slot,
        // including an exhausted last slot. The host learns Done on the next call.
        if cursor.count_root && visited == budget && matches!(action, Slice::Done) {
            action = Slice::Yield;
        }
        if id < end && !matches!(action, Slice::Done) {
            cursor.next = Some(self.key_at(id));
        }
        Ok((Progress { visited, action }, host))
    }

    /// Manual Run shares the exact ticket and settlement path used by scans.
    pub fn prepare_run(&mut self, key: crate::NodeKey, force: bool) -> Result<Ticket, Error> {
        self.reserve_action(key, force, true)
    }

    pub(super) fn actions(&self) -> impl Iterator<Item = &Pending> {
        self.pending.iter().chain(self.outer_actions.iter())
    }

    /// A synchronous hook can run a different task. Suspended preparations
    /// are kept in LIFO order, including any capacity already authorized.
    pub fn prepare_host_action(&mut self, key: crate::NodeKey) -> Result<Ticket, Error> {
        if self.service.recovering() {
            return Err(Error::State("recovery pending"));
        }
        let id = self.slot(key)?;
        if let Some(p) = &self.pending
            && p.id == id
            && p.prior.is_none()
            && !p.authorized
        {
            return Ok(p.ticket.clone());
        }
        if self.actions().any(|p| p.id == id) {
            return Err(Error::State("reentrant run on same task"));
        }
        let nested = self.pending.is_some();
        if let Some(outer) = self.pending.take() {
            self.outer_actions.push(outer);
        }
        let result = self.reserve_action(key, true, self.started(id));
        if nested && result.is_err() {
            self.pending = self.outer_actions.pop();
        }
        result
    }

    pub fn host_ticket(&self, key: crate::NodeKey) -> Option<&Ticket> {
        let id = self.slot(key).ok()?;
        self.pending
            .as_ref()
            .filter(|p| p.id == id)
            .map(|p| &p.ticket)
    }

    pub fn release_host_action(&mut self, ticket: &Ticket, rollback: bool) -> Result<(), Error> {
        let p = self
            .pending
            .as_ref()
            .filter(|p| p.ticket == *ticket)
            .ok_or(Error::AttemptMismatch)?;
        if rollback || p.prior.is_none() {
            self.pending.as_mut().unwrap().authorized = false;
            self.cancel_preparation(ticket)
        } else {
            let id = p.id;
            self.pending = self.outer_actions.pop();
            self.mark(id, crate::Fields::ATTEMPT);
            Ok(())
        }
    }

    fn reserve_action(
        &mut self,
        key: crate::NodeKey,
        force: bool,
        require_begin: bool,
    ) -> Result<Ticket, Error> {
        let id = self.slot(key)?;
        let node = &self.nodes[id];
        if self.pending.is_some()
            || !self.service.running()
            || (require_begin && !self.started(id))
            || !node.kind().is_task()
            || node.runtime.execution.unknown.is_some()
            || (!force && node.status().holds_resources())
            || !self.capacity_available(id)
        {
            return Err(Error::State("run blocked"));
        }
        let ticket = Ticket {
            instance: self.instance,
            path: node.path.clone(),
            generation: node.generation,
            attempt: self
                .last_attempt
                .checked_add(1)
                .ok_or(Error::State("attempt numbers exhausted"))?,
            try_no: node
                .runtime
                .execution
                .try_no
                .checked_add(1)
                .ok_or(Error::State("try count exhausted"))?,
        };
        self.last_attempt = ticket.attempt;
        self.pending = Some(Pending {
            id,
            ticket: ticket.clone(),
            authorized: false,
            require_begin,
            status: node.status(),
            prior: None,
            prior_generation: None,
            prior_task_generation: None,
            generated: None,
        });
        Ok(ticket)
    }

    fn pending_id(&self, ticket: &Ticket, authorized: bool) -> Result<usize, Error> {
        self.pending
            .as_ref()
            .filter(|p| p.ticket == *ticket && p.authorized == authorized)
            .map(|p| p.id)
            .ok_or(Error::AttemptMismatch)
    }

    /// Keep the previous execution available for rollback until the host
    /// finishes before_run. A provisional identity never authorizes a report.
    pub fn prepare_identity(
        &mut self,
        ticket: &Ticket,
        generation: &str,
        details: crate::AttemptDetails,
    ) -> Result<(), Error> {
        let id = self.pending_id(ticket, false)?;
        if self.service.recovering()
            || generation.is_empty()
            || details.attempt_id.as_deref().is_none_or(str::is_empty)
            || details
                .password
                .as_ref()
                .is_none_or(|v| v.expose().is_empty())
            || self.pending.as_ref().unwrap().prior.is_some()
            || self
                .flow_state(id)
                .definition_generation
                .as_deref()
                .is_some_and(|g| g != generation)
        {
            return Err(Error::AttemptMismatch);
        }
        let prior_generation = self
            .flow_state_mut(id)
            .definition_generation
            .replace(generation.into());
        let p = self.pending.as_mut().unwrap();
        p.prior_generation = prior_generation;
        let node = &mut self.nodes[id];
        p.prior_task_generation = node.runtime.task_generation.replace(generation.into());
        p.prior = Some(Box::new(std::mem::replace(
            &mut node.runtime.execution,
            Execution {
                attempt: Some(ticket.attempt),
                try_no: ticket.try_no,
                details: Some(Box::new(details)),
                ..Default::default()
            },
        )));
        p.generated = Some(node.runtime.generated.clone());
        self.refresh_generated(id);
        Ok(())
    }

    fn refresh_generated(&mut self, id: usize) {
        let n = &mut self.nodes[id];
        let e = &n.runtime.execution;
        let g = &mut n.runtime.generated;
        g.insert("TASK", crate::Value::Text(n.spec.name.clone()));
        g.insert("TAKLER_NAME", crate::Value::Text(n.path.clone()));
        g.insert("TAKLER_TRY_NO", crate::Value::Unsigned(e.try_no));
        g.insert(
            "TAKLER_RID",
            e.task_id
                .clone()
                .map_or(crate::Value::Null, crate::Value::Text),
        );
        g.insert(
            "TAKLER_ATTEMPT_ID",
            e.details
                .as_ref()
                .and_then(|d| d.attempt_id.clone())
                .map_or(crate::Value::Null, crate::Value::Text),
        );
    }

    pub fn authorize(&mut self, ticket: &Ticket) -> Result<(), Error> {
        let id = self.pending_id(ticket, false)?;
        let p = self.pending.as_ref().unwrap();
        let n = &self.nodes[id];
        let exec = n.execution();
        let current = if p.prior.is_some() {
            exec.try_no == ticket.try_no && exec.attempt == Some(ticket.attempt)
        } else {
            exec.try_no.checked_add(1) == Some(ticket.try_no)
        };
        if !self.service.running()
            || (p.require_begin && !self.started(id))
            || !self.capacity_available(id)
            || n.status() != p.status
            || n.generation != ticket.generation
            || exec.unknown.is_some()
            || !current
        {
            self.cancel_preparation(ticket)?;
            return Err(Error::State("start blocked"));
        }
        self.pending.as_mut().unwrap().authorized = true;
        Ok(())
    }

    pub fn cancel_preparation(&mut self, ticket: &Ticket) -> Result<(), Error> {
        let id = self.pending_id(ticket, false)?;
        let p = self.pending.take().unwrap();
        self.pending = self.outer_actions.pop();
        self.restore_identity(id, p);
        Ok(())
    }

    fn restore_identity(&mut self, id: usize, p: Pending) {
        if let Some(prior) = p.prior {
            self.nodes[id].runtime.task_generation = p.prior_task_generation;
            self.nodes[id].runtime.execution = *prior;
            self.nodes[id].runtime.generated = p.generated.unwrap();
            self.flow_state_mut(id).definition_generation = p.prior_generation;
        }
    }

    pub fn settle(&mut self, ticket: &Ticket, outcome: Outcome) -> Result<(), Error> {
        self.apply_outcome(ticket, outcome).map(drop)
    }

    pub fn settle_host(
        &mut self,
        ticket: &Ticket,
        outcome: Outcome,
    ) -> Result<Option<HostSettlement>, Error> {
        let p = self.apply_outcome(ticket, outcome)?;
        // A successful first submission may already have external effects.
        // Only a forced retry can reinstate an earlier in-flight identity.
        Ok((p.status.holds_resources() && p.prior.is_some()).then_some(HostSettlement(p)))
    }

    /// An UnsupportedValueError can be raised by a host hook after submission.
    /// Restore the prior identity only while this exact submission is current.
    pub fn rollback_host(&mut self, receipt: HostSettlement) {
        let p = receipt.0;
        if !self.service.recovering()
            && self.waiting(&p.ticket)
            && let Ok(id) = self.id(&p.ticket.path)
        {
            let status = p.status;
            self.restore_identity(id, p);
            self.transition(id, status);
            self.mark(id, crate::Fields::ATTEMPT);
        }
    }

    fn apply_outcome(&mut self, ticket: &Ticket, outcome: Outcome) -> Result<Pending, Error> {
        let id = self.pending_id(ticket, true)?;
        let pending = self.pending.take().unwrap();
        self.pending = self.outer_actions.pop();
        let prepared = pending.prior.is_some();
        let mut execution = if prepared {
            self.mark(self.nodes[id].flow, crate::Fields::RUNTIME);
            std::mem::take(&mut self.nodes[id].runtime.execution)
        } else {
            Execution {
                try_no: ticket.try_no,
                attempt: Some(ticket.attempt),
                ..Default::default()
            }
        };
        let status = match &outcome {
            Outcome::NotStarted(reason) => {
                execution.ended = true;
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
        if prepared {
            self.refresh_generated(id);
        }
        self.mark(id, crate::Fields::ATTEMPT);
        self.transition(id, status);
        if let Outcome::Inline(task_id) = outcome {
            self.report(&ticket.path, ticket.attempt, Report::Init { task_id })?;
            self.report(&ticket.path, ticket.attempt, Report::Complete)?;
        }
        Ok(pending)
    }

    pub fn preparing(&self) -> bool {
        self.actions().any(|p| p.prior.is_some())
    }

    fn waiting(&self, ticket: &Ticket) -> bool {
        if self.actions().any(|p| p.ticket == *ticket) {
            return false;
        }
        self.node(&ticket.path).is_ok_and(|n| {
            ticket.instance == self.instance
                && n.generation == ticket.generation
                && n.runtime.execution.attempt == Some(ticket.attempt)
                && n.runtime.execution.try_no == ticket.try_no
                && n.runtime.status == Status::Submitted
                && n.runtime.execution.unknown.is_none()
        })
    }

    /// Re-resolve a delayed shell start against the current registry. A
    /// retained Python object can acquire a new key after an unrelated Load.
    /// Its definition, attempt and reservations must all still be current.
    pub fn can_launch(&self, key: crate::NodeKey, generation: &str, attempt: &str) -> bool {
        let Ok(id) = self.slot(key) else {
            return false;
        };
        let n = &self.nodes[id];
        let execution = n.execution();
        let Some(serial) = execution.attempt else {
            return false;
        };
        if generation.is_empty()
            || attempt.is_empty()
            || n.kind() != Kind::Shell
            || n.runtime.task_generation.as_deref() != Some(generation)
            || self.flow_state(id).definition_generation.as_deref() != Some(generation)
            || execution
                .details
                .as_deref()
                .and_then(|d| d.attempt_id.as_deref())
                != Some(attempt)
            || n.resources.iter().any(|(owner, name, tokens)| {
                self.pools(*owner)[name].holders.get(&id) != Some(tokens)
            })
        {
            return false;
        }
        self.can_start(&Ticket {
            instance: self.instance,
            path: n.path().to_owned(),
            generation: n.generation,
            attempt: serial,
            try_no: execution.try_no,
        })
    }

    pub fn can_start(&self, ticket: &Ticket) -> bool {
        self.service.running()
            && self.waiting(ticket)
            && self
                .id(&ticket.path)
                .is_ok_and(|id| self.started(id) && self.capacity_available(id))
    }

    /// Withdraw a reservation that was never delivered. Keep operator edits,
    /// latched dependencies and the retry count of already delivered attempts.
    pub fn withdraw_reservation(&mut self, ticket: &Ticket) -> Result<(), Error> {
        self.require_control()?;
        if !self.waiting(ticket) || ticket.try_no == 0 {
            return Err(Error::AttemptMismatch);
        }
        let id = self.id(&ticket.path)?;
        self.nodes[id].runtime.clear_attempt(ticket.try_no - 1);
        self.changed(id, crate::Fields::ATTEMPT);
        self.transition(id, Status::Queued);
        Ok(())
    }

    /// A delayed pre-start rejection or ambiguous external submission.
    /// An init report already proves a successful handoff.
    pub fn submission_failure(
        &mut self,
        ticket: &Ticket,
        uncertain: bool,
        reason: String,
    ) -> Result<bool, Error> {
        if self.service.recovering() || !self.waiting(ticket) {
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
