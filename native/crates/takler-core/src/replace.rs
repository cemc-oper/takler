use crate::{Engine, Error, Id, Kind, Spec, invalid};

impl Engine {
    fn definition_at(&self, id: Id) -> Spec {
        let mut spec = self.nodes[id].spec.clone();
        let mut child = id + 1;
        while child < self.nodes[id].end {
            spec.children.push(self.definition_at(child));
            child = self.nodes[child].end;
        }
        spec
    }

    pub fn load(&mut self, flow: Spec) -> Result<(), Error> {
        if self.index.contains_key(&format!("/{}", flow.name)) {
            return Err(Error::State("duplicate flow"));
        }
        self.install(Some(flow), None)
    }

    pub fn replace(&mut self, path: &str, flow: Spec) -> Result<(), Error> {
        let root = self.id(path)?;
        let old = &self.nodes[root];
        if old.kind() != Kind::Flow || flow.name != old.spec.name {
            return Err(invalid(path, "name_mismatch"));
        }
        self.require_idle(root)?;
        self.install(Some(flow), Some(root))
    }

    pub fn delete_flow(&mut self, path: &str) -> Result<(), Error> {
        let root = self.id(path)?;
        if self.nodes[root].kind() != Kind::Flow {
            return Err(invalid(path, "expected_flow"));
        }
        self.require_idle(root)?;
        self.install(None, Some(root))
    }

    fn require_idle(&self, root: Id) -> Result<(), Error> {
        if self.nodes[root..self.nodes[root].end].iter().any(|n| {
            n.status.holds_resources()
                || n.limits
                    .values()
                    .any(|l| l.used > 0 || !l.holders.is_empty())
        }) {
            return Err(Error::State("flow is busy"));
        }
        Ok(())
    }

    /// Build an isolated candidate. Never edit live references while binding.
    fn install(&mut self, mut incoming: Option<Spec>, replace: Option<Id>) -> Result<(), Error> {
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
            if replace == Some(id) {
                definitions.extend(incoming.take());
            } else {
                definitions.push(self.definition_at(id));
            }
            debug_assert_eq!(n.flow, id);
        }
        definitions.extend(incoming);
        let mut candidate = Self::from_flows(definitions, self.bunch.clone())?;
        let new_root = path.as_deref().map(|p| candidate.id(p)).transpose()?;
        candidate.inherit_keys(self, new_root)?;
        candidate.halted = self.halted;
        candidate.last_attempt = self.last_attempt;
        for id in 0..candidate.nodes.len() {
            if Some(candidate.nodes[id].flow) == new_root {
                continue;
            }
            let old_id = self.id(candidate.nodes[id].path())?;
            let old = &self.nodes[old_id];
            if self.begun.contains(&old_id) {
                candidate.begun.insert(id);
            }
            if old.kind().is_task()
                && old.status.holds_resources()
                && !candidate.capacity_available(id)
            {
                return Err(Error::State("invalid external reservation"));
            }
            candidate.set_only(id, old.status);
            let n = &mut candidate.nodes[id];
            n.execution = old.execution.clone();
            n.suspended = old.suspended;
            n.complete_triggered = old.complete_triggered;
            n.free_trigger = old.free_trigger;
            n.free_time = old.free_time;
            n.events.clone_from(&old.events);
            n.meters.clone_from(&old.meters);
            n.repeat.clone_from(&old.repeat);
        }
        if let (Some(old), Some(new_root), Some(path)) = (replace, new_root, path) {
            candidate.begin_flow(&path)?;
            candidate.nodes[new_root].suspended = self.nodes[old].suspended;
        }
        *self = candidate;
        Ok(())
    }
}
