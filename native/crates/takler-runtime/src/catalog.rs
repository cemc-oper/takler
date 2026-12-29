//! Resolve data-only task definitions against trusted, versioned registrations.
//! A definition carries neither import paths nor executable shell commands.

use crate::Channel;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::HashMap;
use takler_core::{Error, Kind, Spec};

pub const MAX_PAYLOAD: usize = 64 * 1024;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq, Hash)]
#[serde(deny_unknown_fields)]
pub struct Implementation {
    pub type_id: String,
    pub version: u32,
}

impl Implementation {
    pub fn key(&self) -> String {
        format!("{}@{}", self.type_id, self.version)
    }

    fn valid(&self) -> bool {
        self.version > 0
            && self.type_id.len() <= 160
            && self.type_id.contains('.')
            && !self.type_id.starts_with("takler.")
            && self.type_id.split('.').all(|part| {
                !part.is_empty()
                    && part
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
            })
    }
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Action {
    Inline {},
    Python {
        implementation: Implementation,
        inputs: Map<String, Value>,
    },
    Shell {
        implementation: Implementation,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Document {
    flow: Spec,
    actions: Vec<(String, Action)>,
}

pub struct Compiled {
    pub flow: Spec,
    pub ephemeral: bool,
}

#[derive(Default)]
pub struct Catalog {
    implementations: HashMap<Implementation, (Channel, bool)>,
}

impl Catalog {
    /// The host controls this table. Never offer registration through Load.
    pub fn register(
        &mut self,
        implementation: Implementation,
        channel: Channel,
        ephemeral: bool,
    ) -> Result<(), Error> {
        if !implementation.valid() {
            return Err(Error::State("invalid task type or version"));
        }
        if let Some(previous) = self.implementations.get(&implementation) {
            if previous != &(channel, ephemeral) {
                return Err(Error::State("conflicting task registration"));
            }
            return Ok(());
        }
        self.implementations
            .insert(implementation, (channel, ephemeral));
        Ok(())
    }

    fn resolve(
        &self,
        implementation: &Implementation,
        channel: Channel,
        local: bool,
    ) -> Result<bool, Error> {
        match self.implementations.get(implementation) {
            Some(&(expected, ephemeral)) if expected == channel && (local || !ephemeral) => {
                Ok(ephemeral)
            }
            _ => Err(Error::State("missing task implementation or version")),
        }
    }

    /// Bind every executable leaf explicitly. A damaged or omitted mapping
    /// must never turn a Python task into a successful inline task.
    pub fn compile(&self, doc: Document, local: bool) -> Result<Compiled, Error> {
        if doc.flow.type_id != Kind::Flow || doc.actions.is_empty() {
            return Err(Error::State("expected a nonempty flow"));
        }
        let mut actions = HashMap::with_capacity(doc.actions.len());
        for (path, action) in doc.actions {
            if actions.insert(path, action).is_some() {
                return Err(Error::State("duplicate task binding"));
            }
        }
        let mut flow = doc.flow;
        let mut ephemeral = false;
        let mut todo = vec![(String::new(), &mut flow)];
        while let Some((parent, node)) = todo.pop() {
            let path = format!("{parent}/{}", node.name);
            if path.len() > 4096 || node.script_path.is_some() || node.extension.is_some() {
                return Err(Error::State("unexpected path or executable data"));
            }
            if node
                .user_parameters
                .iter()
                .any(|p| p.name == "TAKLER_SHELL_JOB_CMD")
            {
                return Err(Error::State(
                    "install job commands as local shell templates",
                ));
            }
            // Automatic subtree reset or completion can retire a descendant
            // while its worker owns a grant. Require an explicit handoff.
            if node.repeat.is_some() || node.complete_trigger.is_some() {
                return Err(Error::State("automatic subtree resets are unsupported"));
            }
            if !node.type_id.is_task() {
                for child in &mut node.children {
                    todo.push((path.clone(), child));
                }
                continue;
            }
            match (node.type_id, actions.remove(&path)) {
                (Kind::Task, Some(Action::Inline {})) => {}
                (
                    Kind::Task,
                    Some(Action::Python {
                        implementation,
                        inputs,
                    }),
                ) => {
                    ephemeral |= self.resolve(&implementation, Channel::Python, local)?;
                    let data = serde_json::to_vec(&inputs)
                        .map_err(|_| Error::State("invalid task inputs"))?;
                    if data.len() > MAX_PAYLOAD {
                        return Err(Error::State("task inputs exceed 64 KiB"));
                    }
                    node.register(implementation.key(), data)?;
                }
                (Kind::Shell, Some(Action::Shell { implementation })) => {
                    ephemeral |= self.resolve(&implementation, Channel::Shell, local)?;
                    // An opaque lookup key into the service-owned template catalog.
                    node.script_path = Some(implementation.key());
                }
                _ => return Err(Error::State("missing or mismatched task binding")),
            }
        }
        if !actions.is_empty() {
            return Err(Error::State("unknown task binding"));
        }
        Ok(Compiled { flow, ephemeral })
    }
}
