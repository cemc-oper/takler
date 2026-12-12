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
        self.install(flow, None)
    }

    pub fn replace(&mut self, path: &str, flow: Spec) -> Result<(), Error> {
        let root = self.id(path)?;
        let old = &self.nodes[root];
        if old.kind() != Kind::Flow || flow.name != old.spec.name {
            return Err(invalid(path, "name_mismatch"));
        }
        if self.nodes[root..old.end].iter().any(|n| {
            n.status.holds_resources()
                || n.limits
                    .values()
                    .any(|l| l.used > 0 || !l.holders.is_empty())
        }) {
            return Err(Error::State("flow is busy"));
        }
        self.install(flow, Some(root))
    }

    /// Build an isolated candidate. Never edit live references while binding.
    fn install(&mut self, flow: Spec, replace: Option<Id>) -> Result<(), Error> {
        if self.pending.is_some() {
            return Err(Error::State("pending submission"));
        }
        let path = format!("/{}", flow.name);
        let mut incoming = Some(flow);
        let mut definitions = Vec::new();
        for (id, n) in self
            .nodes
            .iter()
            .enumerate()
            .filter(|(_, n)| n.kind() == Kind::Flow)
        {
            if replace == Some(id) {
                definitions.push(incoming.take().expect("one replacement"));
            } else {
                definitions.push(self.definition_at(id));
            }
            debug_assert_eq!(n.flow, id);
        }
        definitions.extend(incoming);
        let mut candidate = Self::from_flows(definitions, self.parameters.clone())?;
        let new_root = candidate.id(&path)?;
        let generation = self.nodes.iter().map(|n| n.generation).max().unwrap_or(0) + 1;
        candidate.halted = self.halted;
        candidate.last_attempt = self.last_attempt;
        for id in 0..candidate.nodes.len() {
            if candidate.nodes[id].flow == new_root {
                candidate.nodes[id].generation = generation;
                continue;
            }
            let old_id = self.id(candidate.nodes[id].path())?;
            let old = &self.nodes[old_id];
            if self.begun.contains(&old_id) {
                candidate.begun.insert(id);
            }
            if old.kind() == Kind::Task
                && old.status.holds_resources()
                && !candidate.capacity_available(id)
            {
                return Err(Error::State("invalid external reservation"));
            }
            candidate.set_only(id, old.status);
            let n = &mut candidate.nodes[id];
            n.generation = old.generation;
            n.execution = old.execution.clone();
            n.suspended = old.suspended;
            n.complete_triggered = old.complete_triggered;
            n.free_trigger = old.free_trigger;
            n.free_time = old.free_time;
            n.events.clone_from(&old.events);
            n.meters.clone_from(&old.meters);
            n.repeat.clone_from(&old.repeat);
        }
        if let Some(old) = replace {
            candidate.begin_flow(&path)?;
            candidate.nodes[new_root].suspended = self.nodes[old].suspended;
        }
        *self = candidate;
        Ok(())
    }
}
