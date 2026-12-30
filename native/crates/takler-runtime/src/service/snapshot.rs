//! Capture a tree revision together with exactly the checks published at
//! that instant. Pagination never calls the scheduler or resolves a trigger.

use super::{Check, Service, owner};
use crate::Handle;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    hash::{BuildHasher, RandomState},
    sync::Arc,
};
use takler_core::{Error, FrozenNode, Kind, RuntimeVersion};
mod detail;
mod export;
pub(crate) use detail::{CHUNK_SIZE, DETAIL_LIMIT};
pub use export::Export;

const BUCKETS: usize = 256;
pub(crate) const PAGE_SIZE: usize = 256;

#[derive(Clone)]
pub(super) struct Checks {
    hash: RandomState,
    parts: Vec<Arc<BTreeMap<String, Check>>>,
}

impl Default for Checks {
    fn default() -> Self {
        // Empty buckets may share an allocation until the first write.
        let empty = Arc::new(BTreeMap::new());
        Self {
            hash: RandomState::new(),
            parts: vec![empty; BUCKETS],
        }
    }
}

impl Checks {
    pub(super) fn iter(&self) -> impl Iterator<Item = (&String, &Check)> {
        self.parts.iter().flat_map(|b| b.iter())
    }

    fn slot(&self, path: &str) -> usize {
        self.hash.hash_one(path) as usize % BUCKETS
    }

    pub(super) fn get(&self, path: &str) -> Option<&Check> {
        self.parts[self.slot(path)].get(path)
    }

    pub(super) fn insert(&mut self, path: String, check: Check) {
        let slot = self.slot(&path);
        Arc::make_mut(&mut self.parts[slot]).insert(path, check);
    }

    pub(super) fn remove(&mut self, path: &str) -> bool {
        let slot = self.slot(path);
        if self.parts[slot].contains_key(path) {
            Arc::make_mut(&mut self.parts[slot]).remove(path);
            return true;
        }
        false
    }

    pub(super) fn clear_flows(&mut self, selected: impl Fn(&str) -> bool) {
        for bucket in &mut self.parts {
            if bucket.keys().any(|key| selected(owner(key))) {
                Arc::make_mut(bucket).retain(|key, _| !selected(owner(key)));
            }
        }
    }
}

/// The internal tree contains credentials. Only expose an explicit summary,
/// even to a manager. The scope is immutable for the lifetime of this view.
pub struct Snapshot {
    tree: Arc<RuntimeVersion>,
    facts: Checks,
    scope: Option<Handle>,
    epoch: u64,
    observation: u64,
    recovering: bool,
    parameters: std::collections::BTreeSet<String>,
    cached: std::sync::Mutex<Option<detail::Encoded>>,
}

impl Service {
    pub fn snapshot(&mut self, scope: Option<Handle>) -> Result<Snapshot, Error> {
        self.selected_snapshot(scope, Vec::new())
    }

    pub fn selected_snapshot(
        &mut self,
        scope: Option<Handle>,
        parameters: Vec<String>,
    ) -> Result<Snapshot, Error> {
        if let Some(handle) = &scope {
            self.validate(handle)?;
        }
        if parameters.len() > 256
            || parameters
                .iter()
                .any(|s| s.is_empty() || s.len() > 256 || s.starts_with("TAKLER_"))
        {
            return Err(Error::State("invalid public parameter selection"));
        }
        Ok(Snapshot {
            tree: self.pin()?,
            facts: self.checks.clone(),
            scope,
            epoch: self.epoch,
            observation: self.observation,
            recovering: self.missing.is_some(),
            parameters: parameters.into_iter().collect(),
            cached: Default::default(),
        })
    }
}

impl Snapshot {
    pub(crate) fn cached_bytes(&self) -> usize {
        self.cached
            .try_lock()
            .ok()
            .and_then(|v| v.as_ref().map(|e| e.text.len()))
            .unwrap_or(0)
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    pub fn stamp(&self) -> Value {
        json!({
            "epoch":self.epoch,"revision":self.tree.revision,
            "observation":self.observation,"scope":self.scope,
        })
    }

    fn node(&self, offset: usize) -> Option<&FrozenNode> {
        match &self.scope {
            Some(v) => self.tree.subtree_at(&v.path, offset),
            None => self.tree.node_at(offset),
        }
    }

    pub(super) fn authorized(&self, path: &str) -> Result<&FrozenNode, Error> {
        let unavailable = Error::State("node outside snapshot");
        if !path.starts_with('/') || self.scope.as_ref().is_some_and(|s| owner(path) != s.path) {
            return Err(unavailable);
        }
        self.tree.node(path).ok_or(unavailable)
    }

    pub(super) fn summary(&self, node: &FrozenNode) -> Result<Value, Error> {
        let kind = match node.spec.type_id {
            Kind::Flow => "flow",
            Kind::Container => "container",
            Kind::Task if node.spec.extension.is_some() => "python",
            Kind::Task => "task",
            Kind::Shell => "shell",
            Kind::Bunch => return Err(Error::State("unexpected bunch in flow")),
        };
        Ok(
            json!({"path":node.path.as_ref(),"kind":kind,"state":node.runtime.status,
            "suspended":node.runtime.suspended,"try_no":node.runtime.execution.try_no,
            "observation":self.facts.get(&node.path)}),
        )
    }

    pub(crate) fn service_state(&self) -> Value {
        json!({"running":self.tree.service.running(),"recovering":self.recovering,
            "halt_causes":self.tree.service.causes()})
    }

    /// Independent requests may retry the same page on the same snapshot.
    /// Offsets are relative to the requested flow, never live engine slots.
    pub fn page(&self, start: usize, limit: usize) -> Result<Value, Error> {
        if !(1..=PAGE_SIZE).contains(&limit) || start.checked_add(limit).is_none() {
            return Err(Error::State("invalid page bounds"));
        }
        let mut rows = Vec::with_capacity(limit);
        for i in start..start + limit {
            let Some(node) = self.node(i) else { break };
            rows.push(self.summary(node)?);
        }
        if start != 0 && rows.is_empty() {
            return Err(Error::State("position outside snapshot"));
        }
        let after = start + rows.len();
        let next = self.node(after).map(|_| after);
        Ok(json!({"stamp":self.stamp(),"start":start,"next":next,"rows":rows}))
    }
}
