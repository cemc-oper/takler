//! Single-writer change aggregation. A commit corresponds to a visible command
//! or scheduling slice. Readers never consume an uncommitted partial update.
use crate::{Engine, Error, Id, NodeKey, Runtime, ServiceState};
use std::{collections::HashMap, sync::Arc};

const MAX_PATH: usize = 4096;
const MAX_CHANGES: usize = 2048;
const SHARD: usize = 256;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Fields(u8);
impl Fields {
    pub const SUMMARY: Self = Self(1);
    pub const RUNTIME: Self = Self(2);
    pub const ARTIFACTS: Self = Self(4);
    pub const PARAMETERS: Self = Self(8);
    pub const DEFINITION: Self = Self(16);
    pub const SERVICE: Self = Self(32);
    pub const STRUCTURE: Self = Self(64);
    pub const ATTEMPT: Self = Self(1 | 2 | 4);

    pub fn contains(self, other: Self) -> bool {
        self.0 & other.0 == other.0
    }
    pub fn groups(self) -> impl Iterator<Item = &'static str> {
        [
            (Self::SUMMARY, "summary"),
            (Self::RUNTIME, "runtime"),
            (Self::ARTIFACTS, "artifacts"),
            (Self::PARAMETERS, "parameters"),
            (Self::DEFINITION, "definition"),
            (Self::SERVICE, "service"),
        ]
        .into_iter()
        .filter_map(move |(flag, name)| self.contains(flag).then_some(name))
    }
}

impl std::ops::BitOr for Fields {
    type Output = Self;
    fn bitor(self, rhs: Self) -> Self {
        Self(self.0 | rhs.0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Change {
    pub path: String,
    pub fields: Fields,
}
#[derive(Debug)]
pub struct ChangeBatch {
    pub revision: u64,
    pub changes: Vec<Change>,
}

#[derive(Debug)]
pub(super) struct Journal {
    pub(super) writes: u64,
    revision: u64,
    pending: Vec<Change>,
    positions: HashMap<String, usize>,
    invalidate_all: bool,
    pinned: Option<Arc<RuntimeVersion>>,
}

impl Default for Journal {
    fn default() -> Self {
        Self {
            revision: 1,
            writes: 0,
            pending: vec![],
            positions: HashMap::new(),
            invalidate_all: false,
            pinned: None,
        }
    }
}

impl Journal {
    pub(super) fn is_dirty(&self) -> bool {
        !self.pending.is_empty()
    }

    pub(super) fn mark(&mut self, path: &str, fields: Fields) {
        self.writes = self.writes.wrapping_add(1);
        if self.invalidate_all {
            return;
        }
        if let Some(&slot) = self.positions.get(path) {
            let old = &mut self.pending[slot];
            old.fields = old.fields | fields;
        } else if path.len() > MAX_PATH
            || self.pending.len() >= MAX_CHANGES
            || (path == "/" && fields.contains(Fields::STRUCTURE))
        {
            self.pending.clear();
            self.positions.clear();
            self.pending.push(Change {
                path: "/".to_owned(),
                fields: Fields::STRUCTURE,
            });
            self.invalidate_all = true;
        } else {
            self.positions.insert(path.to_owned(), self.pending.len());
            self.pending.push(Change {
                path: path.to_owned(),
                fields,
            });
        }
    }
}

/// Immutable private state for service adapters. Public projections use
/// ReadVersion and never receive this type or its credentials.
#[derive(Debug, Clone)]
pub struct RuntimeVersion {
    pub revision: u64,
    pub service: ServiceState,
    index: Arc<HashMap<String, Id>>,
    shards: Vec<Arc<Vec<Arc<FrozenNode>>>>,
}

#[derive(Debug)]
pub struct FrozenNode {
    pub key: NodeKey,
    pub path: Arc<str>,
    pub runtime: Runtime,
}

impl RuntimeVersion {
    pub fn node(&self, path: &str) -> Option<&FrozenNode> {
        let i = *self.index.get(path)?;
        Some(&self.shards[i / SHARD][i % SHARD])
    }
    pub fn nodes(&self) -> impl Iterator<Item = &FrozenNode> {
        self.shards.iter().flat_map(|s| s.iter().map(Arc::as_ref))
    }
}

impl Engine {
    pub(super) fn mark(&mut self, id: Id, fields: Fields) {
        self.journal.mark(self.nodes[id].path(), fields);
    }
    pub fn revision(&self) -> u64 {
        self.journal.revision
    }

    pub fn commit(&mut self) -> Option<ChangeBatch> {
        if self.preparing() || self.journal.pending.is_empty() {
            return None;
        }
        self.journal.revision += 1;
        let revision = self.revision();
        let changes = std::mem::take(&mut self.journal.pending);
        self.journal.positions.clear();
        self.journal.invalidate_all = false;
        if changes.iter().any(|c| c.fields.contains(Fields::STRUCTURE)) {
            self.journal.pinned = None;
        } else if let Some(snapshot) = self.journal.pinned.as_mut() {
            let view = Arc::make_mut(snapshot);
            view.revision = revision;
            view.service.clone_from(&self.service);
            for change in &changes {
                if change.path == "/" {
                    continue;
                }
                let id = self.index[&change.path];
                let dest = &mut Arc::make_mut(&mut view.shards[id / SHARD])[id % SHARD];
                *dest = Arc::new(FrozenNode {
                    key: dest.key,
                    path: dest.path.clone(),
                    runtime: self.nodes[id].runtime.clone(),
                });
            }
        }
        Some(ChangeBatch { revision, changes })
    }

    pub fn pin_runtime(&mut self) -> Result<Arc<RuntimeVersion>, Error> {
        if self.preparing() || !self.journal.pending.is_empty() {
            return Err(Error::State("uncommitted changes"));
        }
        if let Some(snapshot) = &self.journal.pinned {
            return Ok(snapshot.clone());
        }
        let mut shards = Vec::with_capacity(self.nodes.len().div_ceil(SHARD));
        for (i, chunk) in self.nodes.chunks(SHARD).enumerate() {
            shards.push(Arc::new(
                chunk
                    .iter()
                    .enumerate()
                    .map(|(j, n)| {
                        Arc::new(FrozenNode {
                            key: self.key_at(i * SHARD + j),
                            path: n.path().into(),
                            runtime: n.runtime.clone(),
                        })
                    })
                    .collect(),
            ));
        }
        let snapshot = Arc::new(RuntimeVersion {
            index: Arc::new(self.index.clone()),
            revision: self.revision(),
            service: self.service.clone(),
            shards,
        });
        self.journal.pinned = Some(snapshot.clone());
        Ok(snapshot)
    }
}
