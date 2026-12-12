use crate::{Engine, Error, Id, Kind, Node, Status};
use serde::{Deserialize, Serialize};

/// A local attempt number is scoped to this engine. It is never a credential.
#[derive(Default, Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Execution {
    pub try_no: u64,
    pub attempt: Option<u64>,
    pub task_id: Option<String>,
    pub reason: Option<String>,
    pub unknown: Option<String>,
    pub submitted: bool,
    pub started: bool,
    pub ended: bool,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Report {
    Init { task_id: String },
    Complete,
    Abort { reason: String },
}

impl Node {
    pub fn execution(&self) -> &Execution {
        &self.execution
    }
}

impl Engine {
    pub(super) fn submit(&mut self, id: Id) {
        self.last_attempt += 1;
        let e = &mut self.nodes[id].execution;
        *e = Execution {
            try_no: e.try_no + 1,
            attempt: Some(self.last_attempt),
            submitted: true,
            ..Default::default()
        };
        self.transition(id, Status::Submitted);
    }

    /// Child reports are accepted only after authentication by the host.
    pub fn report(&mut self, path: &str, attempt: u64, report: Report) -> Result<(), Error> {
        let id = self.id(path)?;
        let node = &mut self.nodes[id];
        if node.kind() != Kind::Task
            || !node.status.holds_resources()
            || node.execution.attempt != Some(attempt)
        {
            return Err(Error::AttemptMismatch);
        }
        let e = &mut node.execution;
        let status = match report {
            Report::Init { task_id } => {
                if node.status == Status::Active {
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
        self.transition(id, status);
        Ok(())
    }
}
