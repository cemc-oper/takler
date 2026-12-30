//! Resolve data-only task definitions against trusted, versioned registrations.
//! A definition carries neither import paths nor executable shell commands.

use crate::Channel;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::{HashMap, HashSet};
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
    pub(crate) local: HashSet<Implementation>,
}

#[derive(Default)]
pub struct Catalog {
    implementations: HashMap<Implementation, (Channel, bool)>,
}

impl Catalog {
    pub(crate) fn stable_registrations(&self) -> Vec<(Implementation, Channel)> {
        let mut items: Vec<_> = self
            .implementations
            .iter()
            .filter(|(_, (_, local))| !*local)
            .map(|(key, (lane, _))| (key.clone(), *lane))
            .collect();
        items.sort_by(|a, b| {
            a.0.type_id
                .cmp(&b.0.type_id)
                .then(a.0.version.cmp(&b.0.version))
        });
        items
    }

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

    /// Only temporary host registrations can be retired. Stable versions
    /// are service configuration, including versions awaiting their first flow.
    pub(crate) fn prune(&mut self, keep: &HashSet<&Implementation>) -> Vec<String> {
        let mut retired = Vec::new();
        self.implementations.retain(|name, (_, local)| {
            if *local && !keep.contains(name) {
                retired.push(name.key());
                false
            } else {
                true
            }
        });
        retired
    }

    /// Report only versions that can be referenced by a remote definition.
    pub(crate) fn stable_channel(
        &self,
        implementation: &Implementation,
    ) -> Result<Option<Channel>, Error> {
        if !implementation.valid() {
            return Err(Error::State("invalid task type or version"));
        }
        Ok(match self.implementations.get(implementation) {
            Some(&(channel, false)) => Some(channel),
            _ => None,
        })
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
        let mut temporary = HashSet::new();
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
            if let Some(repeat) = &node.repeat
                && (repeat.name.len() > 128
                    || !repeat
                        .name
                        .bytes()
                        .all(|ch| ch.is_ascii_alphanumeric() || ch == b'_')
                    || node.user_parameters.iter().any(|p| p.name == repeat.name)
                    || node.events.iter().any(|e| e.name == repeat.name)
                    || node.meters.iter().any(|m| m.name == repeat.name))
            {
                return Err(Error::State("invalid or shadowed repeat name"));
            }
            if !node.type_id.is_task() {
                for child in &mut node.children {
                    todo.push((path.clone(), child));
                }
                continue;
            }
            match (node.type_id, actions.remove(&path)) {
                (Kind::Task, Some(Action::Inline {})) if node.max_tries == 1 => {}
                (Kind::Task, Some(Action::Inline {})) => {
                    return Err(Error::State("inline tasks cannot retry"));
                }
                (
                    Kind::Task,
                    Some(Action::Python {
                        implementation,
                        inputs,
                    }),
                ) => {
                    let ephemeral = self.resolve(&implementation, Channel::Python, local)?;
                    let data = serde_json::to_vec(&inputs)
                        .map_err(|_| Error::State("invalid task inputs"))?;
                    if data.len() > MAX_PAYLOAD {
                        return Err(Error::State("task inputs exceed 64 KiB"));
                    }
                    node.register(implementation.key(), data)?;
                    if ephemeral {
                        temporary.insert(implementation);
                    }
                }
                (Kind::Shell, Some(Action::Shell { implementation })) => {
                    let ephemeral = self.resolve(&implementation, Channel::Shell, local)?;
                    // An opaque lookup key into the service-owned template catalog.
                    node.script_path = Some(implementation.key());
                    if ephemeral {
                        temporary.insert(implementation);
                    }
                }
                _ => return Err(Error::State("missing or mismatched task binding")),
            }
        }
        if !actions.is_empty() {
            return Err(Error::State("unknown task binding"));
        }
        Ok(Compiled {
            flow,
            ephemeral: !temporary.is_empty(),
            local: temporary,
        })
    }
}
