//! Single-writer change aggregation. A commit corresponds to a visible command
//! or scheduling slice. Readers never consume an uncommitted partial update.
use crate::{Bunch, Engine, Error, Id, NodeKey, Runtime, ServiceState, Spec};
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
/// Coalesced independently from retained paths and public field groups.
#[derive(Default, Debug)]
pub struct Scheduling {
    pub state: bool,
    pub definition: bool,
    pub service: bool,
    pub limit_free: bool,
}

#[derive(Debug)]
pub struct ChangeBatch {
    pub scheduling: Scheduling,
    pub revision: u64,
    pub changes: Vec<Change>,
}

#[derive(Debug)]
pub(super) struct Journal {
    pub(super) scheduling: Scheduling,
    pub(super) writes: u64,
    revision: u64,
    pending: Vec<Change>,
    positions: HashMap<String, usize>,
    invalidate_all: bool,
    pub(super) append_from: Option<Id>,
    pinned: Option<Arc<RuntimeVersion>>,
}

impl Default for Journal {
    fn default() -> Self {
        Self {
            revision: 1,
            scheduling: Scheduling::default(),
            writes: 0,
            pending: vec![],
            positions: HashMap::new(),
            invalidate_all: false,
            append_from: None,
            pinned: None,
        }
    }
}

impl Journal {
    pub(super) fn restored(revision: u64) -> Self {
        Self {
            revision,
            ..Self::default()
        }
    }

    pub(super) fn is_dirty(&self) -> bool {
        !self.pending.is_empty()
    }

    pub(super) fn mark(&mut self, path: &str, fields: Fields) {
        self.append_from = None;
        self.writes = self.writes.wrapping_add(1);
        self.scheduling.definition |= fields.contains(Fields::STRUCTURE);
        self.scheduling.service |= fields.contains(Fields::SERVICE);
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
    root: Arc<Bunch>,
    index: Arc<HashMap<String, Id>>,
    shards: Vec<Arc<Vec<Arc<FrozenNode>>>>,
}

#[derive(Debug)]
pub struct FrozenNode {
    pub key: NodeKey,
    pub path: Arc<str>,
    pub runtime: Runtime,
    pub spec: Arc<Spec>,
}

impl RuntimeVersion {
    pub fn node(&self, path: &str) -> Option<&FrozenNode> {
        let i = *self.index.get(path)?;
        self.node_at(i)
    }
    pub fn node_at(&self, i: usize) -> Option<&FrozenNode> {
        self.shards.get(i / SHARD)?.get(i % SHARD).map(Arc::as_ref)
    }

    /// Relative preorder lookup on this particular snapshot. Position zero
    /// denotes the requested node. A caller cannot step into the next
    /// sibling or a similarly named flow by increasing the offset.
    pub fn subtree_at(&self, path: &str, offset: usize) -> Option<&FrozenNode> {
        let first = *self.index.get(path)?;
        let node = self.node_at(first.checked_add(offset)?)?;
        let suffix = node.path.strip_prefix(path)?;
        (suffix.is_empty() || suffix.starts_with('/')).then_some(node)
    }

    pub fn pool(&self, owner: Option<&str>, name: &str) -> Result<(u32, u32, Vec<&str>), Error> {
        let limits = if let Some(path) = owner {
            &self
                .node(path)
                .ok_or_else(|| Error::NotFound(path.into()))?
                .runtime
                .limits
        } else {
            &self.root.limits
        };
        let limit = limits
            .get(name)
            .ok_or_else(|| Error::NotFound(name.into()))?;
        let mut holders = Vec::with_capacity(limit.holders.len() + limit.external.len());
        for &id in limit.holders.keys() {
            holders.push(
                self.node_at(id)
                    .ok_or(Error::State("unknown holder"))?
                    .path
                    .as_ref(),
            );
        }
        holders.extend(limit.external.keys().map(String::as_str));
        holders.sort_unstable();
        Ok((limit.capacity, limit.used, holders))
    }
    pub fn nodes(&self) -> impl Iterator<Item = &FrozenNode> {
        self.shards.iter().flat_map(|s| s.iter().map(Arc::as_ref))
    }
}

impl Engine {
    pub(super) fn mark(&mut self, id: Id, fields: Fields) {
        self.journal.mark(self.nodes[id].path(), fields);
    }
    pub(super) fn changed(&mut self, id: Id, fields: Fields) {
        self.journal.scheduling.state = true;
        self.mark(id, fields);
    }
    pub fn revision(&self) -> u64 {
        self.journal.revision
    }

    pub fn commit(&mut self) -> Option<ChangeBatch> {
        if self.preparing() || self.journal.pending.is_empty() {
            return None;
        }
        if self.incomplete_claims {
            self.finish_local_import();
        }
        self.journal.revision += 1;
        let revision = self.revision();
        let changes = std::mem::take(&mut self.journal.pending);
        self.journal.positions.clear();
        self.journal.invalidate_all = false;
        if let Some(first) = self.journal.append_from.take() {
            if let Some(mut snapshot) = self.journal.pinned.take() {
                let view = Arc::make_mut(&mut snapshot);
                debug_assert_eq!(view.index.len(), first);
                view.revision = revision;
                let index = Arc::make_mut(&mut view.index);
                index.extend((first..self.nodes.len()).map(|i| (self.nodes[i].path.clone(), i)));
                self.freeze_tail(view, first);
                self.journal.pinned = Some(snapshot);
            }
        } else if changes.iter().any(|c| c.fields.contains(Fields::STRUCTURE)) {
            self.journal.pinned = None;
        } else if let Some(snapshot) = self.journal.pinned.as_mut() {
            let view = Arc::make_mut(snapshot);
            view.revision = revision;
            view.service.clone_from(&self.service);
            for change in &changes {
                if change.path == "/" {
                    view.root = Arc::new(self.bunch.clone());
                    continue;
                }
                let id = self.index[&change.path];
                let dest = &mut Arc::make_mut(&mut view.shards[id / SHARD])[id % SHARD];
                *dest = Arc::new(FrozenNode {
                    key: dest.key,
                    spec: if change.fields.contains(Fields::DEFINITION) {
                        Arc::new(self.nodes[id].spec.clone())
                    } else {
                        dest.spec.clone()
                    },
                    path: dest.path.clone(),
                    runtime: self.nodes[id].runtime.clone(),
                });
            }
        }
        Some(ChangeBatch {
            revision,
            changes,
            scheduling: std::mem::take(&mut self.journal.scheduling),
        })
    }

    fn freeze_tail(&self, view: &mut RuntimeVersion, mut first: Id) {
        let freeze = |i: Id| {
            let node = &self.nodes[i];
            Arc::new(FrozenNode {
                key: self.key_at(i),
                path: node.path().into(),
                spec: Arc::new(node.spec.clone()),
                runtime: node.runtime.clone(),
            })
        };
        if let Some(last) = view.shards.last_mut().filter(|v| v.len() < SHARD) {
            let end = (first + SHARD - last.len()).min(self.nodes.len());
            Arc::make_mut(last).extend((first..end).map(freeze));
            first = end;
        }
        for start in (first..self.nodes.len()).step_by(SHARD) {
            let end = (start + SHARD).min(self.nodes.len());
            view.shards
                .push(Arc::new((start..end).map(freeze).collect()));
        }
    }

    pub fn pin_runtime(&mut self) -> Result<Arc<RuntimeVersion>, Error> {
        if self.preparing() || !self.journal.pending.is_empty() {
            return Err(Error::State("uncommitted changes"));
        }
        if let Some(snapshot) = &self.journal.pinned {
            return Ok(snapshot.clone());
        }
        let mut view = RuntimeVersion {
            index: Arc::new(self.index.clone()),
            root: Arc::new(self.bunch.clone()),
            revision: self.revision(),
            service: self.service.clone(),
            shards: Vec::with_capacity(self.nodes.len().div_ceil(SHARD)),
        };
        self.freeze_tail(&mut view, 0);
        let snapshot = Arc::new(view);
        self.journal.pinned = Some(snapshot.clone());
        Ok(snapshot)
    }
}
