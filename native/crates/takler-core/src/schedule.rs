use super::{Engine, Error, Id, Kind, Status};

impl Status {
    pub fn holds_resources(self) -> bool {
        matches!(self, Self::Submitted | Self::Active)
    }
}

impl Engine {
    pub fn usage(&self, path: &str, name: &str) -> Result<(u32, Vec<&str>), Error> {
        let limit = self
            .node(path)?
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
                let limit = &self.nodes[*owner].limits[name];
                limit.holders.contains_key(&id)
                    || *tokens <= limit.capacity.saturating_sub(limit.used)
            })
    }

    pub(super) fn admission(&mut self, id: Id) -> crate::Decision {
        use crate::Decision;
        let node = &self.nodes[id];
        let action = crate::decide(
            node.kind() == Kind::Task,
            node.status,
            !self.started(id) || self.halted || node.suspended,
            Some(node.free_time || node.minutes.is_empty()),
            || {
                Some(
                    node.complete
                        .as_ref()
                        .is_some_and(|expr| expr.evaluate(self)),
                )
            },
            || {
                Some(
                    node.free_trigger
                        || node.trigger.as_ref().is_none_or(|expr| expr.evaluate(self)),
                )
            },
            || Some(self.capacity_available(id)),
        );
        if action == Decision::Complete {
            self.nodes[id].complete_triggered = true;
            self.transition(id, Status::Complete);
        }
        action
    }

    /// Visit in definition order. The offline executor accepts each submission
    /// before the next task can compete for any of its resources.
    pub fn scan(&mut self) -> Vec<String> {
        let mut submitted = Vec::new();
        if self.start_round(None).is_err() {
            return submitted;
        }
        loop {
            match self
                .next_action(usize::MAX)
                .expect("exclusive offline executor")
            {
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
        submitted
    }

    /// Only a transition across the in-flight boundary changes reservations.
    pub(super) fn set_only(&mut self, id: Id, next: Status) {
        let old = self.nodes[id].status;
        if old == next {
            return;
        }
        if self.nodes[id].kind() == Kind::Task && old.holds_resources() != next.holds_resources() {
            for (owner, name, tokens) in self.nodes[id].resources.clone() {
                let limit = self.nodes[owner]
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
            }
        }
        if !next.holds_resources() {
            self.nodes[id].execution.unknown = None;
        }
        self.nodes[id].status = next;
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
            .any(|n| n.execution.unknown.is_some())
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
                    .is_some_and(|p| self.nodes[p].status == Status::Complete)
            {
                Status::Complete
            } else {
                self.nodes[id].spec.default_node_status
            };
            self.set_only(id, status);
            let node = &mut self.nodes[id];
            node.execution = Default::default();
            node.complete_triggered = false;
            node.free_trigger = false;
            node.free_time = false;
            if (reset_repeat || id != start)
                && let Some(repeat) = node.repeat.as_mut()
            {
                repeat.reset()
            }
            for (dst, spec) in node.events.iter_mut().zip(&node.spec.events) {
                *dst = spec.initial_value
            }
            for (dst, spec) in node.meters.iter_mut().zip(&node.spec.meters) {
                *dst = spec.min_value
            }
        }
    }

    pub(super) fn transition(&mut self, mut id: Id, mut next: Status) {
        // Aggregate in O(tree depth), including for very wide flows.
        const PRIORITY: [Status; 6] = [
            Status::Aborted,
            Status::Active,
            Status::Submitted,
            Status::Queued,
            Status::Complete,
            Status::Unknown,
        ];
        loop {
            let old = self.nodes[id].status;
            if old == next {
                break;
            }
            self.set_only(id, next);
            if next == Status::Complete
                && self.nodes[id].repeat.as_mut().is_some_and(|r| r.advance())
            {
                self.reset_subtree(id, false);
            }
            let Some(parent) = self.nodes[id].parent else {
                break;
            };
            let counts = &self.nodes[parent].child_counts;
            next = PRIORITY
                .into_iter()
                .find(|&state| counts[state as usize] != 0)
                .expect("nonempty parent");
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
