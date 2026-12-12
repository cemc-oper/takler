//! Claims are bound by owner identity and limit name. The holder table
//! records the actual token count, even when a nearer claim shadows another.
use crate::{Engine, Error, Id, NodeKey};

#[derive(Debug, Eq, PartialEq)]
pub struct Claim<'a> {
    pub owner: NodeKey,
    pub name: &'a str,
    pub tokens: u32,
    pub held: u32,
}

impl Engine {
    pub fn usage(&self, path: &str, name: &str) -> Result<(u32, Vec<&str>), Error> {
        let limit = self
            .node(path)?
            .runtime
            .limits
            .get(name)
            .ok_or_else(|| Error::NotFound(name.into()))?;
        let mut paths: Vec<_> = limit
            .holders
            .keys()
            .map(|&id| self.nodes[id].path())
            .collect();
        paths.sort_unstable();
        Ok((limit.used, paths))
    }

    pub(super) fn capacity_available(&self, id: Id) -> bool {
        !self.nodes[id].unresolved
            && self.nodes[id]
                .resources
                .iter()
                .all(|(owner, name, tokens)| {
                    let limit = &self.nodes[*owner].runtime.limits[name];
                    limit.used <= limit.capacity
                        && match limit.holders.get(&id) {
                            Some(held) => held == tokens,
                            None => {
                                let claimed = self
                                    .pending
                                    .as_ref()
                                    .filter(|p| {
                                        p.authorized
                                            && p.id != id
                                            && !limit.holders.contains_key(&p.id)
                                    })
                                    .and_then(|p| {
                                        self.nodes[p.id]
                                            .resources
                                            .iter()
                                            .find(|(o, k, _)| o == owner && k == name)
                                    })
                                    .map_or(0, |(_, _, t)| *t);
                                *tokens <= (limit.capacity - limit.used).saturating_sub(claimed)
                            }
                        }
                })
    }

    pub fn set_capacity(&mut self, path: &str, name: &str, value: u32) -> Result<(), Error> {
        let id = self.id(path)?;
        if let Some(p) = self.pending.as_ref().filter(|p| p.authorized) {
            let limit = self.nodes[id]
                .runtime
                .limits
                .get(name)
                .ok_or_else(|| Error::NotFound(name.into()))?;
            if !limit.holders.contains_key(&p.id)
                && self.nodes[p.id].resources.iter().any(|(owner, key, t)| {
                    *owner == id && key == name && *t > value.saturating_sub(limit.used)
                })
            {
                return Err(Error::State("capacity reserved by authorized submission"));
            }
        }
        let node = &mut self.nodes[id];
        let limit = node
            .runtime
            .limits
            .get_mut(name)
            .ok_or_else(|| Error::NotFound(name.into()))?;
        if limit.used > value {
            return Err(Error::State("capacity below current occupancy"));
        }
        if limit.capacity == value {
            return Ok(());
        }
        limit.capacity = value;
        node.spec
            .limits
            .iter_mut()
            .find(|l| l.name == name)
            .expect("bound capacity")
            .limit = value;
        self.mark(id, crate::Fields::DEFINITION | crate::Fields::RUNTIME);
        Ok(())
    }

    pub fn claims(&self, key: NodeKey) -> Result<Vec<Claim<'_>>, Error> {
        let id = self.slot(key)?;
        Ok(self.nodes[id]
            .resources
            .iter()
            .map(|(owner, name, tokens)| {
                let limit = &self.nodes[*owner].runtime.limits[name];
                Claim {
                    owner: self.key_at(*owner),
                    name,
                    tokens: *tokens,
                    held: limit.holders.get(&id).copied().unwrap_or(0),
                }
            })
            .collect())
    }

    pub fn can_reserve(&self, key: NodeKey) -> Result<bool, Error> {
        Ok(self.capacity_available(self.slot(key)?))
    }

    pub(super) fn account(&mut self, id: Id, acquire: bool) {
        let resources = std::mem::take(&mut self.nodes[id].resources);
        for (owner, name, tokens) in &resources {
            let limit = self.nodes[*owner]
                .runtime
                .limits
                .get_mut(name)
                .expect("bound limit");
            if acquire {
                if limit.holders.contains_key(&id) {
                    continue;
                }
                debug_assert!(*tokens <= limit.capacity - limit.used);
                limit.holders.insert(id, *tokens);
                limit.used += tokens;
            } else if let Some(held) = limit.holders.remove(&id) {
                limit.used -= held;
            } else {
                continue;
            }
            self.mark(*owner, crate::Fields::RUNTIME);
        }
        self.nodes[id].resources = resources;
    }

    /// Check both directions. Identical totals alone cannot detect swapped
    /// holders or a stale dense index after a structural edit.
    pub fn audit_resources(&self) -> Result<(), Error> {
        for (id, n) in self.nodes.iter().enumerate() {
            if n.kind().is_task() && n.status().holds_resources() {
                for (owner, name, tokens) in &n.resources {
                    if self.nodes[*owner].runtime.limits[name].holders.get(&id) != Some(tokens) {
                        return Err(Error::State("missing task reservation"));
                    }
                }
            }
            for (name, limit) in &n.runtime.limits {
                let mut actual = 0_u64;
                for (&key, &held) in &limit.holders {
                    let task = self
                        .nodes
                        .get(key)
                        .ok_or(Error::State("unknown resource holder"))?;
                    if !task.kind().is_task()
                        || !task.status().holds_resources()
                        || !task
                            .resources
                            .iter()
                            .any(|(owner, k, t)| *owner == id && k == name && *t == held)
                    {
                        return Err(Error::State("unexpected task reservation"));
                    }
                    actual += u64::from(held);
                }
                if actual != u64::from(limit.used) || limit.used > limit.capacity {
                    return Err(Error::State("invalid resource total"));
                }
            }
        }
        Ok(())
    }
}
