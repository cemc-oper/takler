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

    fn capacity_available(&self, id: Id) -> bool {
        self.nodes[id]
            .resources
            .iter()
            .all(|(owner, name, tokens)| {
                let limit = &self.nodes[*owner].limits[name];
                *tokens <= limit.capacity.saturating_sub(limit.used)
            })
    }

    fn ready(&self, id: Id) -> bool {
        let node = &self.nodes[id];
        if !self.begun || node.kind() != Kind::Task || node.status != Status::Queued {
            return false;
        }
        let mut cursor = Some(id);
        while let Some(i) = cursor {
            if !self.nodes[i]
                .prerequisites
                .iter()
                .all(|&dep| self.nodes[dep].status == Status::Complete)
            {
                return false;
            }
            cursor = self.nodes[i].parent
        }
        self.capacity_available(id)
    }

    /// Visit in definition order. The offline executor accepts each submission
    /// before the next task can compete for any of its resources.
    pub fn scan(&mut self) -> Vec<String> {
        let mut submitted = Vec::new();
        for id in 0..self.nodes.len() {
            if self.ready(id) {
                self.submit(id);
                submitted.push(self.nodes[id].path.clone());
            }
        }
        submitted
    }

    /// Only a transition across the in-flight boundary changes reservations.
    pub(super) fn transition(&mut self, mut id: Id, mut next: Status) {
        if self.nodes[id].status.holds_resources() != next.holds_resources() {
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
            self.nodes[id].status = next;
            let Some(parent) = self.nodes[id].parent else {
                break;
            };
            let counts = &mut self.nodes[parent].child_counts;
            counts[old as usize] -= 1;
            counts[next as usize] += 1;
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
