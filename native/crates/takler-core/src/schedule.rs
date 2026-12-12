use super::{Engine, Error, Id, Status};

impl Status {
    pub fn holds_resources(self) -> bool {
        matches!(self, Self::Submitted | Self::Active)
    }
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
        self.nodes[id]
            .resources
            .iter()
            .all(|(owner, name, tokens)| {
                let limit = &self.nodes[*owner].runtime.limits[name];
                limit.holders.contains_key(&id)
                    || *tokens <= limit.capacity.saturating_sub(limit.used)
            })
    }

    fn time_ready(&self, id: Id) -> bool {
        let n = &self.nodes[id];
        n.minutes.is_empty()
            || n.runtime.time_free.contains(&true)
            || self
                .flow_state(id)
                .observed_minute
                .is_some_and(|m| n.minutes.contains(&m))
    }

    /// Local dependency checks may complete a node but never start a job.
    pub fn check_dependencies(&mut self, key: crate::NodeKey) -> Result<bool, Error> {
        let id = self.slot(key)?;
        Ok(matches!(
            self.check_node(id)?,
            crate::Decision::Descend | crate::Decision::Submit
        ))
    }

    pub(super) fn admission(&mut self, id: Id) -> Result<crate::Decision, Error> {
        if !self.started(id) || !self.service.running() {
            return Ok(crate::Decision::Skip);
        }
        self.check_node(id)
    }

    fn check_node(&mut self, id: Id) -> Result<crate::Decision, Error> {
        use crate::Decision;
        let node = &self.nodes[id];
        let action = crate::admission::check(
            node.kind().is_task(),
            node.runtime.status,
            node.runtime.suspended,
            || Some(self.time_ready(id)),
            || self.test_trigger(id, true).map(Some),
            || self.test_trigger(id, false).map(Some),
            || Some(self.capacity_available(id)),
        )?;
        if action == Decision::Complete {
            if !self.nodes[id].runtime.complete_triggered {
                self.nodes[id].runtime.complete_triggered = true;
                self.mark(id, crate::Fields::RUNTIME);
            }
            self.transition(id, Status::Complete);
        }
        Ok(action)
    }

    /// Visit in definition order. The offline executor accepts each submission
    /// before the next task can compete for any of its resources.
    pub fn scan(&mut self) -> Result<Vec<String>, Error> {
        let mut submitted = Vec::new();
        self.start_round(None)?;
        loop {
            match self.next_action(usize::MAX)? {
                crate::Slice::Done => break,
                crate::Slice::Yield => continue,
                crate::Slice::Submit(ticket) => {
                    self.authorize(&ticket).expect("no intervening changes");
                    self.settle(&ticket, crate::Outcome::Submitted)
                        .expect("fresh ticket");
                    submitted.push(ticket.path);
                }
            }
        }
        Ok(submitted)
    }

    /// Only a transition across the in-flight boundary changes reservations.
    pub(super) fn set_only(&mut self, id: Id, next: Status) {
        let old = self.nodes[id].runtime.status;
        if old == next {
            return;
        }
        self.mark(id, crate::Fields::SUMMARY);
        if self.nodes[id].kind().is_task() && old.holds_resources() != next.holds_resources() {
            for (owner, name, tokens) in self.nodes[id].resources.clone() {
                let limit = self.nodes[owner]
                    .runtime
                    .limits
                    .get_mut(&name)
                    .expect("bound limit");
                if next.holds_resources() {
                    let previous = limit.holders.insert(id, tokens);
                    debug_assert!(previous.is_none());
                    limit.used += tokens;
                } else if let Some(tokens) = limit.holders.remove(&id) {
                    limit.used -= tokens;
                }
                self.mark(owner, crate::Fields::RUNTIME);
            }
        }
        if !next.holds_resources() && self.nodes[id].runtime.execution.unknown.take().is_some() {
            self.mark(id, crate::Fields::RUNTIME);
        }
        self.nodes[id].runtime.status = next;
        if let Some(parent) = self.nodes[id].parent {
            let counts = &mut self.nodes[parent].child_counts;
            counts[old as usize] -= 1;
            counts[next as usize] += 1;
        }
    }

    pub fn requeue(&mut self, path: &str) -> Result<(), Error> {
        let start = self.id(path)?;
        if !self.started(start) {
            return Err(Error::State("not begun"));
        }
        self.reset_node(self.key_at(start), true)?;
        Ok(())
    }

    /// Unlike the remote requeue command, the local builder can reset nodes
    /// before Begin. The flow guard still prevents automatic submissions.
    pub fn reset_node(&mut self, key: crate::NodeKey, reset_repeat: bool) -> Result<(), Error> {
        let start = self.slot(key)?;
        self.check_reset(start, self.nodes[start].end)?;
        self.reset_subtree(start, reset_repeat);
        Ok(())
    }

    pub(super) fn check_reset(&self, start: Id, end: Id) -> Result<(), Error> {
        if self.nodes[start..end]
            .iter()
            .any(|n| n.runtime.execution.unknown.is_some())
            || self
                .pending
                .as_ref()
                .is_some_and(|(id, _, _)| (start..end).contains(id))
        {
            return Err(Error::State("unresolved submission"));
        }
        Ok(())
    }

    pub(super) fn reset_subtree(&mut self, start: Id, reset_repeat: bool) {
        for id in start..self.nodes[start].end {
            let status = if id != start
                && self.nodes[id]
                    .parent
                    .is_some_and(|p| self.nodes[p].runtime.status == Status::Complete)
            {
                Status::Complete
            } else {
                self.nodes[id].spec.default_node_status
            };
            self.set_only(id, status);
            let node = &mut self.nodes[id];
            let attempt_changed = node.runtime.execution != Default::default();
            let mut changed = node.runtime.complete_triggered
                || node.runtime.free_trigger
                || node.runtime.time_free.contains(&true);
            node.runtime.execution = Default::default();
            node.runtime.complete_triggered = false;
            node.runtime.free_trigger = false;
            node.runtime.time_free.fill(false);
            if reset_repeat && let Some(repeat) = node.runtime.repeat.as_mut() {
                changed |= !repeat.at_start();
                repeat.reset()
            }
            for (dst, spec) in node.runtime.events.iter_mut().zip(&node.spec.events) {
                changed |= *dst != spec.initial_value;
                *dst = spec.initial_value
            }
            for (dst, spec) in node.runtime.meters.iter_mut().zip(&node.spec.meters) {
                changed |= *dst != spec.min_value;
                *dst = spec.min_value
            }
            if attempt_changed {
                self.mark(id, crate::Fields::ATTEMPT);
            } else if changed {
                self.mark(id, crate::Fields::RUNTIME);
            }
        }
    }

    pub fn set_status(
        &mut self,
        key: crate::NodeKey,
        status: Status,
        propagate: bool,
    ) -> Result<(), Error> {
        let id = self.slot(key)?;
        if self.nodes[id].kind().is_task()
            && status.holds_resources()
            && !self.capacity_available(id)
        {
            return Err(Error::State("capacity unavailable"));
        }
        if propagate {
            self.transition(id, status);
        } else {
            self.set_only(id, status);
        }
        Ok(())
    }

    pub(super) fn transition(&mut self, id: Id, next: Status) {
        if self.nodes[id].runtime.status == next {
            return;
        }
        self.set_only(id, next);
        self.swim(id, true);
    }

    /// Recompute every ancestor even when this immediate aggregate is unchanged.
    /// A previous status-only edit may have left higher ancestors unsynchronized.
    pub(super) fn swim(&mut self, mut id: Id, mut advance: bool) {
        loop {
            let next = self.nodes[id].computed_status();
            self.set_only(id, next);
            if advance
                && next == Status::Complete
                && self.nodes[id]
                    .runtime
                    .repeat
                    .as_mut()
                    .is_some_and(|r| r.advance())
            {
                self.mark(id, crate::Fields::RUNTIME);
                self.reset_subtree(id, false);
                // A task repeat invokes swim_status_change_only on its parent.
                // A container recomputes itself and then continues normally.
                advance = !self.nodes[id].kind().is_task();
                if advance {
                    self.set_only(id, self.nodes[id].computed_status());
                }
            } else {
                advance = true;
            }
            let Some(parent) = self.nodes[id].parent else {
                break;
            };
            id = parent;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    #[test]
    fn admission_is_sequential_and_releases_exactly_one_holder() {
        let fixtures: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/chain.json")).unwrap();
        for (case, expected) in [
            (0, vec!["/chain/left"]),
            (1, vec!["/chain/left", "/chain/right"]),
            (2, vec!["/chain/right"]),
        ] {
            let mut e = Engine::new(
                serde_json::from_value(fixtures["cases"][case]["definition"].clone()).unwrap(),
            )
            .unwrap();
            assert!(e.scan().unwrap().is_empty());
            e.begin().unwrap();
            assert_eq!(e.scan().unwrap(), ["/chain/prepare"]);
            e.transition(e.id("/chain/prepare").unwrap(), Status::Complete);
            assert_eq!(e.scan().unwrap(), expected);
            assert_eq!(
                e.usage("/chain", "work").unwrap(),
                (expected.len() as u32, expected.clone())
            );
            assert!(e.scan().unwrap().is_empty());
            e.transition(e.id(expected[0]).unwrap(), Status::Complete);
            assert_eq!(
                e.usage("/chain", "work").unwrap().0,
                expected.len() as u32 - 1
            );
            assert_ne!(e.node("/chain").unwrap().status(), Status::Complete);
        }
    }
}
