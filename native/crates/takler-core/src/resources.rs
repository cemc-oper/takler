//! Claims are bound by owner identity and limit name. The holder table
//! records the actual token count, even when a nearer claim shadows another.
use crate::{Engine, Error, Fields, Id, Limit, NodeKey};
use std::collections::BTreeMap;

#[derive(Debug, Eq, PartialEq)]
pub struct Claim<'a> {
    pub owner: NodeKey,
    pub name: &'a str,
    pub tokens: u32,
    pub held: u32,
}

impl Engine {
    pub(super) fn pools(&self, owner: Option<Id>) -> &BTreeMap<String, Limit> {
        owner.map_or(&self.bunch.limits, |id| &self.nodes[id].runtime.limits)
    }
    fn pools_mut(&mut self, owner: Option<Id>) -> &mut BTreeMap<String, Limit> {
        match owner {
            Some(id) => &mut self.nodes[id].runtime.limits,
            None => &mut self.bunch.limits,
        }
    }
    fn mark_pool(&mut self, owner: Option<Id>, fields: Fields) {
        self.journal.scheduling.state = true;
        if let Some(id) = owner {
            self.mark(id, fields);
        } else {
            self.journal.mark("/", fields);
        }
    }
    pub fn set_bunch_limits(&mut self, pools: Vec<(String, u32)>) -> Result<(), Error> {
        self.require_control()?;
        for (name, capacity) in pools {
            if self
                .bunch
                .limits
                .insert(name, Limit::new(capacity))
                .is_some()
            {
                return Err(Error::State("duplicate Bunch resource"));
            }
        }
        self.bind_resources(0, true)
    }
    pub fn bunch_capacity(&self, name: &str) -> Result<u32, Error> {
        self.bunch
            .limits
            .get(name)
            .map(|l| l.capacity)
            .ok_or_else(|| Error::NotFound(name.into()))
    }
    /// Local Limit methods can explicitly name a path before a corresponding
    /// task exists. Keep such manual reservations out of the task ID table.
    pub fn edit_usage(
        &mut self,
        owner: Option<NodeKey>,
        name: &str,
        operation: &str,
        holder: &str,
        tokens: u32,
    ) -> Result<(), Error> {
        self.require_control()?;
        let id = owner.map(|key| self.slot(key)).transpose()?;
        let task = self
            .id(holder)
            .ok()
            .filter(|&i| self.nodes[i].kind().is_task());
        let limit = self
            .pools_mut(id)
            .get_mut(name)
            .ok_or_else(|| Error::NotFound(name.to_string()))?;
        let before = limit.used;
        match operation {
            "acquire" => {
                if task.is_some_and(|t| limit.holders.contains_key(&t))
                    || limit.external.contains_key(holder)
                {
                    return Ok(());
                }
                let used = limit
                    .used
                    .checked_add(tokens)
                    .ok_or(Error::State("invalid token total"))?;
                if let Some(task) = task {
                    limit.holders.insert(task, tokens);
                } else {
                    limit.external.insert(holder.into(), tokens);
                }
                limit.used = used;
            }
            "release" => {
                let removed = task
                    .and_then(|t| limit.holders.remove(&t))
                    .or_else(|| limit.external.remove(holder));
                if removed.is_none() {
                    return Ok(());
                }
                limit.used = limit.used.saturating_sub(tokens);
            }
            "reset" if before == 0 && limit.holders.is_empty() && limit.external.is_empty() => {
                return Ok(());
            }
            "reset" => {
                limit.used = 0;
                limit.external.clear();
                limit.holders.clear();
            }
            "value" if before == tokens => return Ok(()),
            "value" => limit.used = tokens,
            _ => return Err(Error::State("unknown limit edit")),
        }
        self.journal.scheduling.limit_free |= limit.used < before;
        self.mark_pool(id, Fields::RUNTIME);
        Ok(())
    }

    pub fn restore_usage(
        &mut self,
        owner: Option<NodeKey>,
        name: &str,
        used: u32,
        paths: Vec<String>,
    ) -> Result<(), Error> {
        self.require_control()?;
        let id = owner.map(|key| self.slot(key)).transpose()?;
        let path = id.map_or("/", |i| self.nodes[i].path());
        let (current, holders) = self.usage(path, name)?;
        if current == used && paths.iter().map(String::as_str).eq(holders) {
            return Ok(());
        }
        self.edit_usage(owner, name, "reset", "", 0)?;
        for path in paths {
            let tokens = self
                .id(&path)
                .ok()
                .and_then(|i| {
                    self.nodes[i]
                        .resources
                        .iter()
                        .find(|(o, n, _)| *o == id && n == name)
                })
                .map_or(1, |(_, _, t)| *t);
            self.edit_usage(owner, name, "acquire", &path, tokens)?;
        }
        self.edit_usage(owner, name, "value", "", used)
    }
    pub fn usage(&self, path: &str, name: &str) -> Result<(u32, Vec<&str>), Error> {
        let id = if path == "/" {
            None
        } else {
            Some(self.id(path)?)
        };
        let limit = self
            .pools(id)
            .get(name)
            .ok_or_else(|| Error::NotFound(name.into()))?;
        let mut paths: Vec<_> = limit
            .holders
            .keys()
            .map(|&id| self.nodes[id].path())
            .collect();
        paths.extend(limit.external.keys().map(String::as_str));
        paths.sort_unstable();
        Ok((limit.used, paths))
    }

    pub(super) fn capacity_available(&self, id: Id) -> bool {
        !self.incomplete_claims && self.claims_available(id)
    }

    fn claims_available(&self, id: Id) -> bool {
        !self.nodes[id].unresolved
            && self.nodes[id]
                .resources
                .iter()
                .all(|(owner, name, tokens)| {
                    let limit = &self.pools(*owner)[name];
                    limit.used <= limit.capacity
                        && match limit.holders.get(&id) {
                            Some(held) => held == tokens,
                            None => {
                                let claimed = self.reserved(*owner, name, Some(id));
                                *tokens <= (limit.capacity - limit.used).saturating_sub(claimed)
                            }
                        }
                })
    }

    fn reserved(&self, owner: Option<Id>, name: &str, except: Option<Id>) -> u32 {
        let Some(limit) = self.pools(owner).get(name) else {
            return 0;
        };
        self.actions()
            .filter(|p| p.authorized && Some(p.id) != except && !limit.holders.contains_key(&p.id))
            .filter_map(|p| {
                self.nodes[p.id]
                    .resources
                    .iter()
                    .find(|(o, n, _)| *o == owner && n == name)
            })
            .fold(0, |sum, (_, _, tokens)| sum.saturating_add(*tokens))
    }

    pub fn set_capacity(&mut self, path: &str, name: &str, value: u32) -> Result<(), Error> {
        self.require_control()?;
        let id = if path == "/" {
            None
        } else {
            Some(self.id(path)?)
        };
        let reserved = self.reserved(id, name, None);
        let limit = self
            .pools_mut(id)
            .get_mut(name)
            .ok_or_else(|| Error::NotFound(name.into()))?;
        if limit.used > value {
            return Err(Error::State("capacity below current occupancy"));
        }
        if reserved > value - limit.used {
            return Err(Error::State("capacity reserved by authorized submission"));
        }
        if limit.capacity == value {
            return Ok(());
        }
        let grew = value > limit.capacity;
        limit.capacity = value;
        self.journal.scheduling.limit_free |= grew;
        if let Some(id) = id {
            self.nodes[id]
                .spec
                .limits
                .iter_mut()
                .find(|l| l.name == name)
                .expect("bound capacity")
                .limit = value;
        }
        self.mark_pool(id, Fields::DEFINITION | Fields::RUNTIME);
        Ok(())
    }

    pub fn claims(&self, key: NodeKey) -> Result<Vec<Claim<'_>>, Error> {
        let id = self.slot(key)?;
        Ok(self.nodes[id]
            .resources
            .iter()
            .map(|(owner, name, tokens)| {
                let limit = &self.pools(*owner)[name];
                Claim {
                    owner: owner.map_or_else(|| self.bunch_key(), |id| self.key_at(id)),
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

    /// Reconcile a status-only edit without exposing a partial acquisition.
    pub fn reconcile_limits(&mut self, key: NodeKey) -> Result<(), Error> {
        self.require_control()?;
        let id = self.slot(key)?;
        if !self.nodes[id].kind().is_task() {
            return Err(Error::State("expected task"));
        }
        let acquire = self.nodes[id].runtime.status.holds_resources();
        if acquire && !self.claims_available(id) {
            return Err(Error::State("capacity unavailable"));
        }
        self.account(id, acquire);
        if self.incomplete_claims {
            self.finish_local_import();
        }
        Ok(())
    }

    pub(super) fn account(&mut self, id: Id, acquire: bool) {
        let resources = std::mem::take(&mut self.nodes[id].resources);
        for (owner, name, tokens) in &resources {
            let limit = self.pools_mut(*owner).get_mut(name).expect("bound limit");
            if acquire {
                if limit.holders.contains_key(&id) {
                    continue;
                }
                debug_assert!(*tokens <= limit.capacity - limit.used);
                limit.holders.insert(id, *tokens);
                limit.used += tokens;
            } else if let Some(held) = limit.holders.remove(&id) {
                limit.used = limit.used.saturating_sub(held);
            } else {
                continue;
            }
            self.journal.scheduling.limit_free |= !acquire;
            self.mark_pool(*owner, Fields::RUNTIME);
        }
        self.nodes[id].resources = resources;
    }

    /// Local status-only edits are readable. Block new launches until the
    /// builder has reconciled the reservations of all running tasks.
    pub fn finish_local_import(&mut self) {
        self.incomplete_claims = self.check_claims().is_err()
            || self
                .nodes
                .iter()
                .flat_map(|n| n.runtime.limits.values())
                .chain(self.bunch.limits.values())
                .any(|pool| {
                    let held: u64 = pool.holders.values().map(|&n| u64::from(n)).sum();
                    held > u64::from(pool.used)
                });
    }

    fn check_claims(&self) -> Result<(), Error> {
        for (id, n) in self.nodes.iter().enumerate() {
            if n.kind().is_task() && n.status().holds_resources() {
                if n.unresolved {
                    return Err(Error::State("unresolved task reservation"));
                }
                for (owner, name, tokens) in &n.resources {
                    if self.pools(*owner)[name].holders.get(&id) != Some(tokens) {
                        return Err(Error::State("missing task reservation"));
                    }
                }
            }
        }
        Ok(())
    }

    /// Check both directions. Identical totals alone cannot detect swapped
    /// holders or a stale dense index after a structural edit.
    pub fn audit_resources(&self) -> Result<(), Error> {
        self.check_claims()?;
        for id in (0..self.nodes.len()).map(Some).chain(std::iter::once(None)) {
            for (name, limit) in self.pools(id) {
                if !limit.external.is_empty() {
                    return Err(Error::State("unexpected external holder"));
                }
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
