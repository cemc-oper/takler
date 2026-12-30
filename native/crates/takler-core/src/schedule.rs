use super::{Engine, Error, Id, Status};

/// Public categories only. No expressions, references or resource names.
pub type Check = (String, &'static str, Option<bool>);

/// Effects which require the owner to retire cached observations or outputs.
/// Track these roots even when a large update collapses into one change.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SubtreeEffect {
    Completed(String),
    Repeated(String),
}

impl Status {
    pub fn holds_resources(self) -> bool {
        matches!(self, Self::Submitted | Self::Active)
    }
}

impl Engine {
    /// In the service, a completion expression skips a whole idle branch.
    /// The local Python builder continues to own its own traversal semantics.
    pub fn manage_subtrees(&mut self) {
        self.effects.get_or_insert_default();
    }

    pub fn take_subtree_effects(&mut self) -> Vec<SubtreeEffect> {
        self.effects
            .as_mut()
            .map(std::mem::take)
            .unwrap_or_default()
    }

    fn record_subtree(&mut self, id: Id, repeated: bool) {
        let Some(effects) = self.effects.as_mut() else {
            return;
        };
        let path = &self.nodes[id].path;
        // Observations collected earlier in this slice describe the previous
        // iteration. Keep the completion check on the root of a skipped branch.
        if let Some(checks) = self.observations.as_mut() {
            checks.retain(|(p, ..)| {
                !(repeated && p == path
                    || p.strip_prefix(path.as_str())
                        .is_some_and(|tail| tail.starts_with('/')))
            });
        }
        effects.push(if repeated {
            SubtreeEffect::Repeated(path.clone())
        } else {
            SubtreeEffect::Completed(path.clone())
        });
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
        // Expose readiness to observers, suppress the automatic completion
        // effect until reconciliation has explicitly released the registry.
        let decision = if self.service.recovering() {
            self.decision(id)?
        } else {
            self.check_node(id)?
        };
        Ok(matches!(
            decision,
            crate::Decision::Descend | crate::Decision::Submit
        ))
    }

    pub(super) fn admission(&mut self, id: Id) -> Result<crate::Decision, Error> {
        if !self.started(id) || !self.service.running() {
            return Ok(crate::Decision::Skip);
        }
        self.check_node(id)
    }

    /// Recheck a previously visited shell path without running an ancestor's
    /// completion effect or a Python dependency resolver a second time.
    pub fn candidate_ready(
        &mut self,
        key: crate::NodeKey,
        delegated: impl Fn(crate::NodeKey) -> bool,
    ) -> Result<bool, Error> {
        let id = self.slot(key)?;
        if self.nodes[id].kind() != crate::Kind::Shell
            || !self.started(id)
            || !self.service.running()
        {
            return Ok(false);
        }
        if self.blocked_ancestor(id, &delegated)?.is_some() || delegated(key) {
            return Ok(false);
        }
        Ok(self.observe_decision(id)? == crate::Decision::Submit)
    }

    /// The host can change a container after the cursor passed it. A resume
    /// must not start a descendant through a now closed path. Read guards only,
    /// leaving completion effects to the ordinary full pass scheduled by edits.
    pub(super) fn blocked_ancestor(
        &self,
        id: Id,
        delegated: &impl Fn(crate::NodeKey) -> bool,
    ) -> Result<Option<Id>, Error> {
        let mut ancestors = Vec::new();
        let mut parent = self.nodes[id].parent;
        while let Some(i) = parent {
            ancestors.push(i);
            parent = self.nodes[i].parent;
        }
        for i in ancestors.into_iter().rev() {
            if delegated(self.key_at(i)) || self.decision(i)? != crate::Decision::Descend {
                return Ok(Some(i));
            }
        }
        Ok(None)
    }

    /// Begin a bounded host slice. Local queries never run a scan to
    /// populate this buffer. The next slice replaces undrained observations.
    pub fn start_checks(&mut self) {
        self.observations = Some(Vec::new());
    }

    pub fn take_checks(&mut self) -> Vec<Check> {
        self.observations.take().unwrap_or_default()
    }

    fn decision(&self, id: Id) -> Result<crate::Decision, Error> {
        self.guard_result(id).map(|(decision, _, _)| decision)
    }

    fn observe_decision(&mut self, id: Id) -> Result<crate::Decision, Error> {
        let (decision, reason, completion) = self.guard_result(id)?;
        if let Some(checks) = &mut self.observations
            && (!reason.is_empty() || completion.is_some())
        {
            checks.push((self.nodes[id].path.clone(), reason, completion));
        }
        Ok(decision)
    }

    fn guard_result(&self, id: Id) -> Result<(crate::Decision, &'static str, Option<bool>), Error> {
        let node = &self.nodes[id];
        // Only the closure actually invoked by admission can supply a fact.
        let blocked = std::cell::Cell::new("");
        let mut completion = None;
        let action = crate::admission::check(
            node.kind().is_task(),
            node.runtime.status,
            node.runtime.suspended,
            || {
                let ready = self.time_ready(id);
                if !ready {
                    blocked.set("time");
                }
                Some(ready)
            },
            || {
                let met = self.test_trigger(id, true)?;
                if node.spec.complete_trigger.is_some() {
                    completion = Some(met);
                }
                if met {
                    blocked.set("completion");
                }
                Ok(Some(met))
            },
            || {
                let ready = self.test_trigger(id, false)?;
                if !ready {
                    blocked.set("dependency");
                }
                Ok(Some(ready))
            },
            || {
                let ready = self.capacity_available(id);
                if !ready {
                    blocked.set("limit");
                }
                Some(ready)
            },
        )?;
        if matches!(action, crate::Decision::Descend | crate::Decision::Submit)
            && (!node.minutes.is_empty() || node.spec.trigger.is_some())
        {
            blocked.set("checked");
        }
        Ok((action, blocked.get(), completion))
    }

    fn check_node(&mut self, id: Id) -> Result<crate::Decision, Error> {
        use crate::Decision;
        let action = self.observe_decision(id)?;
        if action == Decision::Complete {
            let subtree = self.effects.is_some() && !self.nodes[id].kind().is_task();
            if subtree {
                if self.nodes[id].runtime.complete_triggered
                    && self.nodes[id].status() == Status::Complete
                {
                    return Ok(action);
                }
                // An aborted sibling can mask an active task in the parent's
                // aggregate state. Check all actual holders before any edit.
                if self.nodes[id + 1..self.nodes[id].end]
                    .iter()
                    .any(|n| n.kind().is_task() && n.status().holds_resources())
                {
                    if let Some((_, reason, _)) =
                        self.observations.as_mut().and_then(|v| v.last_mut())
                    {
                        *reason = "completion_wait";
                    }
                    return Ok(Decision::Skip);
                }
            }
            if !self.nodes[id].runtime.complete_triggered {
                self.nodes[id].runtime.complete_triggered = true;
                self.changed(id, crate::Fields::RUNTIME);
            }
            if subtree {
                self.record_subtree(id, false);
                for child in (id + 1..self.nodes[id].end).rev() {
                    self.set_only(child, Status::Complete);
                }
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
        self.assign_status(id, next, true)
    }

    /// The public status-only setter leaves resource reconciliation to its
    /// caller. The regular scheduler always updates both together.
    pub fn set_raw_status(&mut self, key: crate::NodeKey, next: Status) -> Result<(), Error> {
        self.require_control()?;
        let id = self.slot(key)?;
        self.assign_status(id, next, false);
        Ok(())
    }

    fn assign_status(&mut self, id: Id, next: Status, account: bool) {
        let old = self.nodes[id].runtime.status;
        if old == next {
            return;
        }
        self.changed(id, crate::Fields::SUMMARY);
        if account
            && self.nodes[id].kind().is_task()
            && old.holds_resources() != next.holds_resources()
        {
            self.account(id, next.holds_resources());
        }
        if !next.holds_resources() && self.nodes[id].runtime.execution.unknown.take().is_some() {
            self.changed(id, crate::Fields::RUNTIME);
        }
        self.nodes[id].runtime.status = next;
        if let Some(parent) = self.nodes[id].parent {
            let counts = &mut self.nodes[parent].child_counts;
            counts[old as usize] -= 1;
            counts[next as usize] += 1;
        }
    }

    pub fn requeue(&mut self, path: &str) -> Result<(), Error> {
        self.require_control()?;
        let start = self.id(path)?;
        if !self.started(start) {
            return Err(Error::State("not begun"));
        }
        self.reset_node(self.key_at(start), true)?;
        Ok(())
    }

    /// Service operation. The low-level requeue remains status-only for
    /// callers that reset several siblings before propagating once.
    pub fn requeue_and_propagate(&mut self, path: &str) -> Result<(), Error> {
        self.requeue(path)?;
        let start = self.id(path)?;
        // A completed flow must no longer look terminal while this task
        // waits on a new dependency. A manual reset is not a completion
        // and must never advance a parent's repeat counter.
        let mut parent = self.nodes[start].parent;
        while let Some(id) = parent {
            self.set_only(id, self.nodes[id].computed_status());
            parent = self.nodes[id].parent;
        }
        Ok(())
    }

    /// Unlike the remote requeue command, the local builder can reset nodes
    /// before Begin. The flow guard still prevents automatic submissions.
    pub fn reset_node(&mut self, key: crate::NodeKey, reset_repeat: bool) -> Result<(), Error> {
        self.require_control()?;
        let start = self.slot(key)?;
        self.check_reset(start, self.nodes[start].end)?;
        self.reset_subtree(start, reset_repeat);
        Ok(())
    }

    pub(super) fn check_reset(&self, start: Id, end: Id) -> Result<(), Error> {
        if self.nodes[start..end]
            .iter()
            .any(|n| n.runtime.execution.unknown.is_some())
            || self.actions().any(|p| (start..end).contains(&p.id))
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
            // A requeued attempt must no longer bind the prior host identifiers.
            node.runtime.generated.retain(|k, _| {
                !matches!(
                    *k,
                    "TAKLER_RID" | "TAKLER_ATTEMPT_ID" | "TAKLER_JOB" | "TAKLER_JOBOUT"
                )
            });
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
                self.changed(id, crate::Fields::ATTEMPT);
            } else if changed {
                self.changed(id, crate::Fields::RUNTIME);
            }
        }
    }

    pub fn set_status(
        &mut self,
        key: crate::NodeKey,
        status: Status,
        propagate: bool,
    ) -> Result<(), Error> {
        self.require_control()?;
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
                self.record_subtree(id, true);
                self.changed(id, crate::Fields::RUNTIME | crate::Fields::PARAMETERS);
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
