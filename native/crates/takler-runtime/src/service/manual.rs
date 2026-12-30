//! Scoped operator actions. Only the attempt owner can release a live grant.
use super::{Run, Service};
use crate::{Dispatch, Handle, Notice};
use serde_json::{Value, json};
use takler_core::{Control, Error, Status};

impl Run {
    pub(super) fn output_size(path: &str, result: &Value) -> usize {
        if result.is_null() {
            0
        } else {
            result.to_string().len() + path.len() + 5
        }
    }

    fn clear_output(&mut self, path: &str) {
        if let Some(output) = self.outputs.remove(path) {
            self.output_bytes -= Self::output_size(path, &output);
        }
    }

    fn clear_attempt(&mut self, path: &str) {
        self.clear_output(path);
        self.commands.remove(path);
        self.reconciled.remove(path);
    }
}

impl Service {
    /// Reserve one task immediately, bypassing only time and trigger gates.
    /// The driver must save the returned notices before handing any to workers.
    pub fn run_task(
        &mut self,
        path: &str,
        expected: &Handle,
    ) -> Result<(Value, Vec<Notice>), Error> {
        if self.missing.is_some() {
            return Err(Error::State("recovery pending"));
        }
        self.manual_target(path, expected)?;
        let node = self.engine.node(path)?;
        if !node.kind().is_task() || node.status() != Status::Queued {
            return Err(Error::State("run_task requires a queued task"));
        }
        let mut at = Some(node);
        while let Some(current) = at {
            if current.suspended()
                || current.status() == Status::Complete
                || self.engine.evaluate_trigger(current.path(), true)?
            {
                return Err(Error::State("run blocked by suspension or completion"));
            }
            at = self.engine.parent(current.path())?;
        }
        if !self.attempts.available(node.attributes()) {
            return Err(Error::State("executor full"));
        }
        let ticket = self.engine.prepare_run(self.engine.key(path)?, false)?;
        self.attempts.stage(&mut self.engine, ticket)?;
        self.metrics.staged += 1;
        self.publish(false, true)?;
        let notices = self.attempts.take_staged();
        let counts = &mut self
            .runs
            .get_mut(super::owner(path))
            .expect("manual flow")
            .scheduling;
        counts.staged += 1;
        counts.manual += 1;
        counts.inline += u64::from(notices.is_empty());
        Ok((self.control_result(path)?, notices))
    }

    fn manual_target(&self, path: &str, expected: &Handle) -> Result<(), Error> {
        let run = self.validate_target(path, expected)?;
        if run.handle.run == 0 {
            return Err(Error::State("run not begun"));
        }
        if run.cancelled {
            return Err(Error::State("cancelled run"));
        }
        // Includes reservations, detached workers, ambiguous submissions
        // and finished children whose local command hasn't returned yet.
        if self.attempts.active().any(|(t, _, _)| {
            t.path == path
                || t.path
                    .strip_prefix(path)
                    .is_some_and(|s| s.starts_with('/'))
        }) {
            return Err(Error::State("outstanding attempt in target subtree"));
        }
        Ok(())
    }

    pub(super) fn manual_control(
        &mut self,
        path: &str,
        expected: &Handle,
        action: Control,
    ) -> Result<Value, Error> {
        self.manual_target(path, expected)?;
        let node = self.engine.node(path)?;
        match action {
            Control::Free(_) => {
                if node.status() != Status::Queued {
                    return Err(Error::State("free_dep requires a queued node"));
                }
                self.engine.control(path, action)?;
                if self.checks.remove(path)
                    && let Some(recent) = &mut self.recent
                {
                    recent.add(path, None)
                }
            }
            Control::Requeue | Control::Force { .. } => {
                let reset = if let Control::Force { status, recursive } = action {
                    if !matches!(status, Status::Queued | Status::Complete | Status::Aborted) {
                        return Err(Error::State("cannot manufacture an attempt"));
                    }
                    if !recursive && !node.kind().is_task() {
                        return Err(Error::State("force on a group or flow requires recursive"));
                    }
                    self.engine.control(path, action)?;
                    status == Status::Queued
                } else {
                    self.engine.requeue_and_propagate(path)?;
                    true
                };
                self.clear_branch(path, reset)?;
            }
            _ => unreachable!("manual operation"),
        }
        self.publish(false, true)?;
        self.control_result(path)
    }

    // A large reset can coalesce into one structural change. Clear exactly
    // this subtree independently of that journal, including automatic resets.
    pub(super) fn clear_branch(&mut self, path: &str, reset: bool) -> Result<(), Error> {
        let run = self.runs.get_mut(super::owner(path)).unwrap();
        for item in self.engine.subtree(path)? {
            if self.checks.remove(item.path())
                && let Some(recent) = &mut self.recent
            {
                recent.add(item.path(), None)
            }
            if reset {
                run.clear_attempt(item.path());
            } else if item.status() != Status::Complete {
                run.clear_output(item.path());
            }
        }
        Ok(())
    }

    fn control_result(&self, path: &str) -> Result<Value, Error> {
        let node = self.engine.node(path)?;
        Ok(
            json!({"path":path,"state":node.status(),"attempt":node.execution().attempt,
            "try_no":node.execution().try_no,"revision":self.engine.revision(),"epoch":self.epoch}),
        )
    }
}
