use crate::{Engine, Error, Id, Kind, NodeKey, Spec, invalid};

enum Installation<'a> {
    Local,
    Replacement(Option<(&'a str, &'a str)>),
}

impl Engine {
    fn definition_at(&self, id: Id, export: bool) -> Spec {
        let node = &self.nodes[id];
        let mut spec = node.spec.clone();
        // Previously deferred Python expressions must not be parsed as an
        // accidental side effect of editing an unrelated branch. Successfully
        // bound expressions, including inbound references, are always checked.
        if !export {
            if node.trigger.get().is_none() {
                spec.trigger = None;
            }
            if node.complete.get().is_none() {
                spec.complete_trigger = None;
            }
        }
        let mut child = id + 1;
        while child < self.nodes[id].end {
            spec.children.push(self.definition_at(child, export));
            child = self.nodes[child].end;
        }
        spec
    }

    /// Export the same scheduling shape used for local, remote and recovery inputs.
    pub fn definition(&self, path: &str) -> Result<Spec, Error> {
        Ok(self.definition_at(self.id(path)?, true))
    }

    pub fn load(&mut self, flow: Spec) -> Result<(), Error> {
        if self.index.contains_key(&format!("/{}", flow.name)) {
            return Err(Error::State("duplicate flow"));
        }
        self.load_many(vec![flow])
    }

    /// Attach a previously unstarted host definition without renumbering
    /// the existing arena. Pending local references need the regular rebuild
    /// so they can be rebound against the new Flow.
    pub fn load_generated(&mut self, flow: Spec, generation: &str) -> Result<bool, Error> {
        if generation.is_empty() {
            return Err(Error::State("missing definition generation"));
        }
        if self.nodes.iter().any(|n| n.unresolved) || self.incomplete_claims {
            return Ok(false);
        }
        let start = self.nodes.len();
        let clean = !self.journal.is_dirty();
        self.load(flow)?;
        // load() validates the entire suffix before exposing any of it.
        // All new task attempts share the definition identity of this flow.
        for node in &mut self.nodes[start..] {
            if let Some(state) = &mut node.runtime.flow_state {
                state.definition_generation = Some(generation.to_owned());
            } else if node.kind().is_task() {
                node.runtime.task_generation = Some(generation.to_owned());
            }
        }
        // An isolated suffix cannot change an existing path or slot. A
        // later mark in this transaction revokes the proof, even for the
        // same path. Mixed changes take the normal structural rebuild.
        if clean {
            self.journal.append_from = Some(start);
        }
        Ok(true)
    }

    /// Stage construction first so later flows can satisfy earlier references.
    /// The caller holds the only mutable borrow. On error discard the whole tail.
    pub fn load_many(&mut self, flows: Vec<Spec>) -> Result<(), Error> {
        self.require_control()?;
        if self.pending.is_some() {
            return Err(Error::State("pending submission"));
        }
        let first = self.nodes.len();
        let serial = self.last_serial;
        let generation = self.last_generation;
        let result = (|| {
            for flow in flows {
                self.last_generation = self
                    .last_generation
                    .checked_add(1)
                    .ok_or(Error::State("flow generation exhausted"))?;
                self.insert(flow, None, self.last_generation, false)?;
            }
            self.bind_from(first, false, &mut |_| {})
        })();
        if result.is_err() {
            for node in self.nodes.drain(first..) {
                // A duplicate can refer to a previously published index entry.
                if self.index.get(&node.path).is_some_and(|&id| id >= first) {
                    self.index.remove(&node.path);
                }
                self.slots.remove(&node.serial);
            }
            self.last_serial = serial;
            self.last_generation = generation;
        } else {
            let mut next = first;
            while next < self.nodes.len() {
                self.journal
                    .mark(self.nodes[next].path(), crate::Fields::STRUCTURE);
                next = self.nodes[next].end;
            }
        }
        result
    }

    pub fn replace(&mut self, path: &str, flow: Spec) -> Result<(), Error> {
        self.replace_checked(self.key(path)?, flow, None)
    }

    /// A prepared host candidate must still identify the same live flow at
    /// publication. No mutable borrow survives construction callbacks.
    pub fn replace_checked(
        &mut self,
        expected: NodeKey,
        flow: Spec,
        clock: Option<(&str, &str)>,
    ) -> Result<(), Error> {
        let root = self.slot(expected)?;
        let old = &self.nodes[root];
        if old.kind() != Kind::Flow || flow.name != old.spec.name {
            return Err(invalid(old.path(), "name_mismatch"));
        }
        self.install(Some(flow), root, Installation::Replacement(clock))
    }

    /// Local Bunch.add_flow permits same-name registration and does not
    /// automatically Begin a fresh flow or inherit the old suspension.
    pub fn attach(&mut self, flow: Spec) -> Result<NodeKey, Error> {
        let path = format!("/{}", flow.name);
        if let Some(root) = self.index.get(&path).copied() {
            self.install(Some(flow), root, Installation::Local)?;
        } else {
            self.load(flow)?;
        }
        self.key(&path)
    }

    /// Local detachment revokes handles including an outstanding shell start.
    /// Retained flows still have to bind against the remaining forest.
    pub fn detach(&mut self, flow: NodeKey) -> Result<(), Error> {
        let root = self.slot(flow)?;
        if self.nodes[root].kind() != Kind::Flow {
            return Err(Error::State("expected flow"));
        }
        self.install(None, root, Installation::Local)
    }

    pub fn delete_flow(&mut self, path: &str) -> Result<(), Error> {
        let root = self.id(path)?;
        if self.nodes[root].kind() != Kind::Flow {
            return Err(invalid(path, "expected_flow"));
        }
        self.require_idle(root)?;
        self.install(None, root, Installation::Local)
    }

    /// Edit a local subtree without replacing unrelated handles. New children
    /// start unknown until explicitly requeued or the flow begins.
    pub fn append_child(&mut self, parent: NodeKey, child: Spec) -> Result<NodeKey, Error> {
        let path = format!("{}/{}", self.lookup(parent)?.path(), child.name);
        self.edit_child(self.slot(parent)?, None, Some(child))?;
        self.key(&path)
    }

    pub fn replace_child(&mut self, key: NodeKey, child: Spec) -> Result<NodeKey, Error> {
        let id = self.slot(key)?;
        let parent = self.nodes[id]
            .parent
            .ok_or(Error::State("expected a child"))?;
        let path = format!("{}/{}", self.nodes[parent].path(), child.name);
        self.edit_child(parent, Some(id), Some(child))?;
        self.key(&path)
    }

    pub fn delete_child(&mut self, key: NodeKey) -> Result<(), Error> {
        let id = self.slot(key)?;
        let parent = self.nodes[id]
            .parent
            .ok_or(Error::State("expected a child"))?;
        self.edit_child(parent, Some(id), None)
    }

    fn edit_child(
        &mut self,
        parent: Id,
        old: Option<Id>,
        child: Option<Spec>,
    ) -> Result<(), Error> {
        self.require_control()?;
        if self.pending.is_some() {
            return Err(Error::State("pending submission"));
        }
        if let Some(id) = old {
            self.require_idle(id)?;
        }
        let path = self.nodes[parent].path();
        let fresh = child.as_ref().map(|c| format!("{path}/{}", c.name));
        let mut definitions: Vec<_> = self
            .nodes
            .iter()
            .enumerate()
            .filter(|(_, n)| n.kind() == Kind::Flow)
            .map(|(id, _)| self.definition_at(id, false))
            .collect();
        let mut names = path[1..].split('/');
        let mut parent_spec = find_mut(&mut definitions, names.next().expect("flow"))?;
        for name in names {
            parent_spec = find_mut(&mut parent_spec.children, name)?;
        }
        let children = &mut parent_spec.children;
        let slot = if let Some(old) = old {
            let i = children
                .iter()
                .position(|c| c.name == self.nodes[old].spec.name)
                .ok_or(Error::State("missing child"))?;
            children.remove(i);
            i
        } else {
            children.len()
        };
        if let Some(child) = child {
            children.insert(slot, child)
        }
        let mut candidate = self.build_candidate(definitions, fresh.as_deref())?;
        candidate.journal = std::mem::take(&mut self.journal);
        candidate
            .journal
            .mark(self.nodes[parent].path(), crate::Fields::STRUCTURE);
        *self = candidate;
        Ok(())
    }

    fn require_idle(&self, root: Id) -> Result<(), Error> {
        let range = root..self.nodes[root].end;
        if self.nodes[range.clone()].iter().any(|n| {
            n.runtime.status.holds_resources()
                || n.runtime
                    .limits
                    .values()
                    .any(|l| l.used > 0 || !l.holders.is_empty())
        }) || self.nodes.iter().any(|n| {
            n.runtime
                .limits
                .values()
                .any(|l| l.holders.keys().any(|id| range.contains(id)))
        }) {
            return Err(Error::State("flow is busy"));
        }
        Ok(())
    }

    /// Build an isolated candidate. Never edit live references while binding.
    fn install(
        &mut self,
        mut incoming: Option<Spec>,
        replace: Id,
        mode: Installation<'_>,
    ) -> Result<(), Error> {
        self.require_control()?;
        if self.pending.is_some() {
            return Err(Error::State("pending submission"));
        }
        let path = incoming.as_ref().map(|flow| format!("/{}", flow.name));
        let mut definitions = Vec::new();
        for (id, n) in self
            .nodes
            .iter()
            .enumerate()
            .filter(|(_, n)| n.kind() == Kind::Flow)
        {
            if replace == id {
                definitions.extend(incoming.take());
            } else {
                definitions.push(self.definition_at(id, false));
            }
            debug_assert_eq!(n.flow, id);
        }
        definitions.extend(incoming);
        let mut candidate = self.build_candidate(definitions, path.as_deref())?;
        if let Installation::Replacement(clock) = mode {
            let path = path.as_deref().expect("replacement has a candidate");
            candidate.bind_inbound(path)?;
            match clock {
                Some((initial, real)) => candidate.begin_at(Some(path), false, initial, real)?,
                None => candidate.begin_flow(path)?,
            }
            let new_root = candidate.id(path)?;
            self.require_idle(replace)?;
            candidate.nodes[new_root].runtime.suspended = self.nodes[replace].runtime.suspended;
        }
        candidate.journal = std::mem::take(&mut self.journal);
        candidate
            .journal
            .mark(self.nodes[replace].path(), crate::Fields::STRUCTURE);
        *self = candidate;
        Ok(())
    }

    fn build_candidate(&self, definitions: Vec<Spec>, fresh: Option<&str>) -> Result<Self, Error> {
        let mut bunch = self.bunch.clone();
        for limit in bunch.limits.values_mut() {
            *limit = crate::Limit::new(limit.capacity);
        }
        let mut candidate = Self::from_flows(definitions, bunch)?;
        let new_root = fresh.map(|p| candidate.id(p)).transpose()?;
        let inserted = new_root
            .map(|id| id..candidate.nodes[id].end)
            .unwrap_or_default();
        candidate.inherit_keys(self, new_root)?;
        candidate.service = self.service.clone();
        candidate.effects.clone_from(&self.effects);
        candidate.last_attempt = self.last_attempt;
        for id in 0..candidate.nodes.len() {
            if inserted.contains(&id) {
                continue;
            }
            let old_id = self.id(candidate.nodes[id].path())?;
            let old = &self.nodes[old_id];
            if old.kind().is_task()
                && old.runtime.status.holds_resources()
                && !candidate.capacity_available(id)
            {
                return Err(Error::State("invalid external reservation"));
            }
            candidate.set_only(id, old.runtime.status);
            let n = &mut candidate.nodes[id];
            if old.trigger.get().is_none() {
                n.spec.trigger.clone_from(&old.spec.trigger);
            }
            if old.complete.get().is_none() {
                n.spec
                    .complete_trigger
                    .clone_from(&old.spec.complete_trigger);
            }
            // Occupancy is rebuilt from the new arena's task indices.
            let limits = std::mem::take(&mut n.runtime.limits);
            n.runtime.clone_from(&old.runtime);
            n.runtime.limits = limits;
        }
        candidate.audit_resources()?;
        Ok(candidate)
    }
}

fn find_mut<'s>(children: &'s mut [Spec], name: &str) -> Result<&'s mut Spec, Error> {
    children
        .iter_mut()
        .find(|c| c.name == name)
        .ok_or(Error::State("missing definition"))
}
