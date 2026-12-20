use crate::{Engine, Error, Execution, Id, Status};

#[derive(Debug, Clone, Copy, serde::Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Dependency {
    All,
    Time,
    Trigger,
}

#[derive(Debug, Clone, Copy, serde::Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Control {
    Begin { force: bool },
    Suspend,
    Resume,
    Requeue,
    Free(Dependency),
    Force { status: Status, recursive: bool },
    ForceEvent(bool),
    Run { force: bool },
}

impl Engine {
    pub fn halt(&mut self, halted: bool) {
        self.set_halt(crate::HaltCause::Manual, halted)
    }

    /// Execute in command order. Failure on one path does not suppress the rest.
    pub fn batch(&mut self, paths: &[&str], action: Control) -> Vec<Result<(), Error>> {
        paths.iter().map(|p| self.control(p, action)).collect()
    }

    pub fn control(&mut self, path: &str, action: Control) -> Result<(), Error> {
        if !matches!(action, Control::Suspend) {
            self.require_control()?;
        }
        if let Control::ForceEvent(value) = action {
            let (owner, name) = path
                .rsplit_once(':')
                .ok_or(Error::State("expected an event path"))?;
            let id = self.id(owner)?;
            if !self.started(id) {
                return Err(Error::State("not begun"));
            }
            let node = &mut self.nodes[id];
            let index = node
                .spec
                .events
                .iter()
                .position(|x| x.name == name)
                .ok_or_else(|| Error::NotFound(path.into()))?;
            if node.runtime.events[index] != value {
                node.runtime.events[index] = value;
                self.changed(id, crate::Fields::RUNTIME);
            }
            return Ok(());
        }
        let id = self.id(path)?;
        match action {
            Control::Begin { force } => return self.begin_selected(Some(path), force),
            Control::Suspend | Control::Resume => {
                let suspended = matches!(action, Control::Suspend);
                if self.nodes[id].runtime.suspended != suspended {
                    self.nodes[id].runtime.suspended = suspended;
                    self.changed(id, crate::Fields::SUMMARY);
                }
            }
            _ if !self.started(id) => return Err(Error::State("not begun")),
            Control::Requeue => return self.requeue(path),
            Control::Free(dep) => {
                let node = &mut self.nodes[id];
                let before = node.runtime.free_trigger;
                let time_change = matches!(dep, Dependency::All | Dependency::Time)
                    && node.runtime.time_free.contains(&false);
                node.runtime.free_trigger |= node.spec.trigger.is_some()
                    && matches!(dep, Dependency::All | Dependency::Trigger);
                if matches!(dep, Dependency::All | Dependency::Time) {
                    node.runtime.time_free.fill(true);
                }
                if time_change || node.runtime.free_trigger != before {
                    self.changed(id, crate::Fields::RUNTIME);
                }
            }
            Control::Run { force } => {
                let ticket = self.prepare_run(self.key_at(id), force)?;
                self.authorize(&ticket)?;
                self.settle(&ticket, crate::Outcome::Submitted)?;
            }
            Control::Force { status, recursive } => self.force(id, status, recursive)?,
            Control::ForceEvent(_) => unreachable!(),
        }
        Ok(())
    }

    /// A verified external result can predate the first attempt visible in
    /// this snapshot. Preserve the absence of credentials and reservations.
    pub fn resolve_missing(
        &mut self,
        permit: u128,
        key: crate::NodeKey,
        generation: &str,
        status: Status,
    ) -> Result<(), Error> {
        self.require_recovery(permit)?;
        let id = self.slot(key)?;
        let node = &self.nodes[id];
        let exec = node.execution();
        if !node.kind().is_task()
            || !self.started(id)
            || !matches!(status, Status::Complete | Status::Aborted)
            || node.status() != Status::Queued
            || exec.try_no != 0
            || exec.attempt.is_some()
            || exec
                .details
                .as_ref()
                .is_some_and(|d| d.attempt_id.is_some() || d.password.is_some())
            || self.flow_state(id).definition_generation.as_deref() != Some(generation)
        {
            return Err(Error::AttemptMismatch);
        }
        let mut ancestor = Some(id);
        while let Some(next) = ancestor {
            let n = &self.nodes[next];
            if n.runtime.repeat.is_some() {
                return Err(Error::State("ambiguous iteration"));
            }
            ancestor = n.parent;
        }
        self.force(id, status, false)
    }

    fn force(&mut self, start: Id, status: Status, recursive: bool) -> Result<(), Error> {
        let end = if recursive {
            self.nodes[start].end
        } else {
            start + 1
        };
        if self.pending.is_some() {
            return Err(Error::State("pending submission"));
        }
        // Validate the whole subtree before changing any reservation.
        for id in start..end {
            let node = &self.nodes[id];
            if node.runtime.execution.unknown.is_some()
                && (recursive || !matches!(status, Status::Complete | Status::Aborted))
            {
                return Err(Error::State(
                    "unknown submission requires direct terminal force",
                ));
            }
            if status.holds_resources()
                && node.kind().is_task()
                && (!node.runtime.status.holds_resources()
                    || node.runtime.execution.attempt.is_none()
                    || node.runtime.execution.try_no == 0
                    || (self.flow_state(id).definition_generation.is_some()
                        && node.runtime.execution.details.as_ref().is_none_or(|d| {
                            d.attempt_id.as_deref().is_none_or(str::is_empty)
                                || d.password.as_ref().is_none_or(|p| p.expose().is_empty())
                        }))
                    || !self.capacity_available(id))
            {
                return Err(Error::State("force requires a current attempt"));
            }
        }
        for id in (start..end).rev() {
            if status == Status::Queued {
                let next = Execution {
                    try_no: self.nodes[id].runtime.execution.try_no,
                    ..Default::default()
                };
                if self.nodes[id].runtime.execution != next {
                    self.nodes[id].runtime.execution = next;
                    self.nodes[id].runtime.generated.retain(|k, _| {
                        !matches!(
                            *k,
                            "TAKLER_RID" | "TAKLER_ATTEMPT_ID" | "TAKLER_JOB" | "TAKLER_JOBOUT"
                        )
                    });
                    self.changed(id, crate::Fields::ATTEMPT);
                }
            }
            if id == start && !recursive {
                self.transition(id, status)
            } else {
                self.set_only(id, status)
            }
        }
        if recursive {
            self.swim(start, true);
        }
        Ok(())
    }
}
