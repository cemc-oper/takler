use crate::{Engine, Error, Node, Status};
use serde::{Deserialize, Serialize};

/// A local attempt number is scoped to this engine. It is never a credential.
#[derive(Default, Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Execution {
    #[serde(skip)]
    pub details: Option<Box<crate::AttemptDetails>>,
    pub try_no: u64,
    pub attempt: Option<u64>,
    pub task_id: Option<String>,
    pub reason: Option<String>,
    pub unknown: Option<String>,
    pub submitted: bool,
    pub started: bool,
    pub ended: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Report {
    Init { task_id: String },
    Complete,
    Abort { reason: String },
}

impl Node {
    pub fn execution(&self) -> &Execution {
        &self.runtime.execution
    }
}

/// The host authenticates a child separately. Even an authenticated child
/// cannot report against a terminal, detached or superseded execution.
pub fn accepts_report<T: PartialEq>(
    state: Status,
    attached: bool,
    expected: Option<T>,
    presented: T,
) -> bool {
    attached && state.holds_resources() && expected == Some(presented)
}

pub fn launch_allowed(
    state: Status,
    current: bool,
    begun: bool,
    running: bool,
    unknown: bool,
) -> bool {
    state == Status::Submitted && current && begun && running && !unknown
}

impl Engine {
    /// Reopen one confirmed failure only. The owner first retires the old
    /// grant and checks cancellation, ambiguity and recovery. Keep the date,
    /// latched dependencies and manual holds. Progress belongs to the old try.
    pub fn retry_failed(&mut self, path: &str, attempt: u64) -> Result<bool, Error> {
        self.require_control()?;
        let id = self.id(path)?;
        let node = &mut self.nodes[id];
        let execution = node.execution();
        if node.status() != Status::Aborted
            || !node.kind().is_task()
            || execution.attempt != Some(attempt)
            || !execution.ended
            || execution.unknown.is_some()
            || execution.try_no >= u64::from(node.spec.max_tries)
        {
            return Ok(false);
        }
        let tried = execution.try_no;
        node.runtime.clear_attempt(tried);
        for (value, event) in node.runtime.events.iter_mut().zip(&node.spec.events) {
            *value = event.initial_value;
        }
        for (value, meter) in node.runtime.meters.iter_mut().zip(&node.spec.meters) {
            *value = meter.min_value;
        }
        self.changed(id, crate::Fields::ATTEMPT);
        self.transition(id, Status::Queued);
        Ok(true)
    }

    /// Child reports are accepted only after authentication by the host.
    pub fn report(&mut self, path: &str, attempt: u64, report: Report) -> Result<(), Error> {
        self.require_control()?;
        self.report_at(self.id(path)?, attempt, report, None)
    }

    pub(super) fn report_at(
        &mut self,
        id: usize,
        attempt: u64,
        report: Report,
        when: Option<String>,
    ) -> Result<(), Error> {
        let preparing = self.actions().any(|p| p.id == id && p.prior.is_some());
        let node = &mut self.nodes[id];
        if preparing
            || !accepts_report(
                node.runtime.status,
                node.kind().is_task(),
                node.runtime.execution.attempt,
                attempt,
            )
        {
            return Err(Error::AttemptMismatch);
        }
        let e = &mut node.runtime.execution;
        let status = match report {
            Report::Init { task_id } => {
                if node.runtime.status == Status::Active {
                    return if e.task_id.as_ref() == Some(&task_id) {
                        Ok(())
                    } else {
                        Err(Error::ConflictingTaskId)
                    };
                }
                e.task_id = Some(task_id);
                e.started = true;
                Status::Active
            }
            Report::Complete => {
                e.ended = true;
                Status::Complete
            }
            Report::Abort { reason } => {
                e.reason = Some(reason);
                e.ended = true;
                Status::Aborted
            }
        };
        e.unknown = None;
        if let Some(details) = e.details.as_deref_mut() {
            if status == Status::Active {
                if details.started_at.is_none() {
                    details.started_at = when;
                }
            } else {
                details.ended_at = when;
            }
        }
        self.mark(
            id,
            if status == Status::Active {
                crate::Fields::RUNTIME | crate::Fields::ARTIFACTS
            } else {
                crate::Fields::RUNTIME
            },
        );
        self.transition(id, status);
        Ok(())
    }
}
