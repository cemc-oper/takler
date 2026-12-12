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

    pub(super) fn admission(&mut self, id: Id) -> Result<crate::Decision, Error> {
        use crate::Decision;
        let node = &self.nodes[id];
        let failure = std::cell::Cell::new(None);
        let evaluate = |complete| {
            let expr = match self.resolve_trigger(id, complete) {
                Ok(Some(expr)) => expr,
                Ok(None) => return Some(!complete),
                Err(error) => {
                    failure.set(Some(error));
                    return None;
                }
            };
            if if complete {
                node.runtime.free_complete_trigger
            } else {
                node.runtime.free_trigger
            } {
                return Some(true);
            }
            match expr.test(self) {
                Ok(v) => Some(v),
                Err(error) => {
                    failure.set(Some(Error::Evaluation {
                        path: node.path.clone(),
                        error,
                    }));
                    None
                }
            }
        };
        let action = crate::decide(
            node.kind().is_task(),
            node.runtime.status,
            !self.started(id) || !self.service.running() || node.runtime.suspended,
            Some(node.minutes.is_empty() || node.runtime.time_free.contains(&true)),
            || evaluate(true),
            || evaluate(false),
            || Some(self.capacity_available(id)),
        );
        if let Some(error) = failure.into_inner() {
            return Err(error);
        }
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
    pub fn scan(&mut self) -> Vec<String> {
        self.try_scan().unwrap_or_default()
    }

    pub fn try_scan(&mut self) -> Result<Vec<String>, Error> {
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
        if self.nodes[start..self.nodes[start].end]
            .iter()
            .any(|n| n.runtime.execution.unknown.is_some())
            || self.pending.is_some()
        {
            return Err(Error::State("unresolved submission"));
        }
        self.reset_subtree(start, true);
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
            if (reset_repeat || id != start)
                && let Some(repeat) = node.runtime.repeat.as_mut()
            {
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

    pub(super) fn transition(&mut self, mut id: Id, mut next: Status) {
        // Aggregate in O(tree depth), including for very wide flows.
        loop {
            let old = self.nodes[id].runtime.status;
            if old == next {
                break;
            }
            self.set_only(id, next);
            if next == Status::Complete
                && self.nodes[id]
                    .runtime
                    .repeat
                    .as_mut()
                    .is_some_and(|r| r.advance())
            {
                self.mark(id, crate::Fields::RUNTIME);
                self.reset_subtree(id, false);
            }
            let Some(parent) = self.nodes[id].parent else {
                break;
            };
            next = self.nodes[parent].computed_status();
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
            assert!(e.scan().is_empty());
            e.begin().unwrap();
            assert_eq!(e.scan(), ["/chain/prepare"]);
            e.transition(e.id("/chain/prepare").unwrap(), Status::Complete);
            assert_eq!(e.scan(), expected);
            assert_eq!(
                e.usage("/chain", "work").unwrap(),
                (expected.len() as u32, expected.clone())
            );
            assert!(e.scan().is_empty());
            e.transition(e.id(expected[0]).unwrap(), Status::Complete);
            assert_eq!(
                e.usage("/chain", "work").unwrap().0,
                expected.len() as u32 - 1
            );
            assert_ne!(e.node("/chain").unwrap().status(), Status::Complete);
        }
    }
}
