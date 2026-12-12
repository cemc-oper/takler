//! Ordered best effort. Classify each target before moving on, including
//! repeated paths that collapse into a single publication hint.
use crate::{Control, Engine, Error, Source};
use serde::Serialize;

#[derive(Debug, Serialize)]
pub struct Item {
    pub index: usize,
    pub target: String,
    pub flag: u8,
    pub effect: &'static str,
}

#[derive(Debug, Serialize)]
pub struct Batch {
    pub flag: u8,
    pub results: Vec<Item>,
}

impl Engine {
    pub fn control_batch(&mut self, mut paths: Vec<String>, action: Control) -> Batch {
        if paths.is_empty() {
            if matches!(action, Control::Begin { .. }) {
                paths = self.flows().map(|n| n.path().to_owned()).collect();
            } else {
                return Batch {
                    flag: 15,
                    results: vec![],
                };
            }
        }
        let mut failed = false;
        let results = paths
            .into_iter()
            .enumerate()
            .map(|(index, target)| {
                let before = self.journal.writes;
                let flag = self.control_item(&target, action).err().unwrap_or(0);
                failed |= flag != 0;
                let effect = match (flag, self.journal.writes != before) {
                    (0, true) => "applied",
                    (_, false) => "none",
                    _ => "partial",
                };
                Item {
                    index,
                    target,
                    flag,
                    effect,
                }
            })
            .collect();
        Batch {
            flag: if failed { 16 } else { 0 },
            results,
        }
    }

    fn control_item(&mut self, target: &str, action: Control) -> Result<(), u8> {
        let (path, attr) = target
            .split_once(':')
            .map_or((target, None), |(p, a)| (p, Some(a)));
        let force = matches!(action, Control::Force { .. } | Control::ForceEvent(_));
        let begin = matches!(action, Control::Begin { .. });
        let parts = path.strip_prefix('/').ok_or(11)?;
        if parts.split('/').any(|s| matches!(s, "" | "." | ".."))
            || (begin && parts.contains('/'))
            || attr.is_some_and(|s| !force || s.is_empty() || s.contains(':'))
        {
            return Err(11);
        }
        let id = self.id(path).map_err(|_| 10)?;
        if force {
            let event = if let Some(attr) = attr {
                Some(matches!(
                    self.variable_source(id, attr).ok_or(10)?,
                    Source::Event(_)
                ))
            } else {
                None
            };
            if !self.started(id) {
                return Err(14);
            }
            if event == Some(false) {
                return Err(12);
            }
            if event.is_some() != matches!(action, Control::ForceEvent(_)) {
                return Err(13);
            }
        }
        if matches!(action, Control::Run { .. })
            && self.started(id)
            && !self.nodes[id].kind().is_task()
        {
            return Err(12);
        }
        self.control(target, action).map_err(|e| match e {
            Error::NotFound(_) => 10,
            Error::State(_) => 14,
            Error::AttemptMismatch => 32,
            Error::ConflictingTaskId => 31,
            Error::Definition { .. } => 15,
            Error::Evaluation { .. } => 99,
        })
    }
}
