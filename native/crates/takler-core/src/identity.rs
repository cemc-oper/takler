//! Opaque process-local references. These are neither protocol IDs nor credentials.
use crate::{Control, Engine, Error, Id, Node};
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT: AtomicU64 = AtomicU64::new(1);

pub(super) fn instance() -> Result<u64, Error> {
    NEXT.try_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
        .map_err(|_| Error::State("instance identity exhausted"))
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct NodeKey {
    instance: u64,
    pub(super) generation: u64,
    serial: u64,
}

impl Engine {
    pub fn bunch_key(&self) -> NodeKey {
        NodeKey {
            instance: self.instance,
            serial: 0,
            generation: 0,
        }
    }

    pub fn key(&self, path: &str) -> Result<NodeKey, Error> {
        Ok(self.key_at(self.id(path)?))
    }

    pub(super) fn key_at(&self, id: Id) -> NodeKey {
        let n = &self.nodes[id];
        NodeKey {
            instance: self.instance,
            generation: n.generation,
            serial: n.serial,
        }
    }

    pub(super) fn slot(&self, key: NodeKey) -> Result<Id, Error> {
        self.slots
            .get(&key.serial)
            .copied()
            .filter(|&id| self.key_at(id) == key)
            .ok_or(Error::State("stale node reference"))
    }

    pub fn lookup(&self, key: NodeKey) -> Result<&Node, Error> {
        Ok(&self.nodes[self.slot(key)?])
    }

    pub fn control_key(&mut self, key: NodeKey, action: Control) -> Result<(), Error> {
        let path = self.lookup(key)?.path().to_owned();
        self.control(&path, action)
    }

    /// Restore stable identities on an isolated candidate before publication.
    /// Dense indices can move when an earlier sibling grows or disappears.
    pub(super) fn inherit_keys(&mut self, old: &Self, incoming: Option<Id>) -> Result<(), Error> {
        self.instance = old.instance;
        self.last_serial = old.last_serial;
        let fresh = incoming
            .map(|id| id..self.nodes[id].end)
            .unwrap_or_default();
        let new_flow = incoming.is_some_and(|id| self.nodes[id].flow == id);
        self.last_generation = old
            .last_generation
            .checked_add(u64::from(new_flow))
            .ok_or(Error::State("flow generation exhausted"))?;
        let generation = if let Some(id) = incoming.filter(|_| !new_flow) {
            old.node(self.nodes[self.nodes[id].flow].path())?.generation
        } else {
            self.last_generation
        };
        self.slots.clear();
        for (id, node) in self.nodes.iter_mut().enumerate() {
            if fresh.contains(&id) {
                self.last_serial = self
                    .last_serial
                    .checked_add(1)
                    .ok_or(Error::State("node identity exhausted"))?;
                node.serial = self.last_serial;
                node.generation = generation;
            } else {
                let original = old.node(&node.path)?;
                node.serial = original.serial;
                node.generation = original.generation;
            }
            self.slots.insert(node.serial, id);
        }
        Ok(())
    }
}
