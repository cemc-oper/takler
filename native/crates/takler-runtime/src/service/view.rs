//! Read-only projections. Execution credentials remain in the service.
use super::{FLOW_BATCH_LIMIT, RESULT_BUDGET, Run, Service, owner, snapshot::PAGE_SIZE};
use crate::{Channel, EMBEDDED_API, Handle, Implementation, MAX_PAYLOAD, Stage};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
use takler_core::{Error, Status};

#[derive(Clone, Copy, Default)]
struct Activity {
    active: bool,
    uncertain: bool,
}

impl Activity {
    fn observe(&mut self, stage: Stage) {
        self.active = true;
        self.uncertain |= matches!(stage, Stage::Uncertain | Stage::Detached);
    }
}

impl Service {
    pub(super) fn phase(&self, path: &str) -> Result<&'static str, Error> {
        self.run_phase(&self.runs[path], || {
            let mut activity = Activity::default();
            for (ticket, _, stage) in self.attempts.active() {
                if owner(&ticket.path) == path {
                    activity.observe(stage);
                    if activity.uncertain {
                        break;
                    }
                }
            }
            activity
        })
    }

    fn run_phase(
        &self,
        run: &Run,
        activity: impl FnOnce() -> Activity,
    ) -> Result<&'static str, Error> {
        if run.handle.run == 0 {
            return Ok("loaded");
        }
        if run.due.is_some() {
            return Ok("scheduled");
        }
        let Activity { active, uncertain } = activity();
        if uncertain {
            return Ok("uncertain");
        }
        if run.cancelled {
            return Ok(if active { "cancelling" } else { "cancelled" });
        }
        if !active {
            let path = &run.handle.path;
            match self.engine.node(path)?.status() {
                Status::Complete => return Ok("complete"),
                Status::Aborted if !self.rotation.contains(self.engine.key(path)?) => {
                    return Ok("failed");
                }
                _ => {}
            }
        }
        Ok(if run.suspended || !self.engine.service().running() {
            "paused"
        } else {
            "running"
        })
    }

    /// Bound work by the requested names, independent of tree and catalog size.
    pub(super) fn capabilities(&self, requested: &[Implementation]) -> Result<Value, Error> {
        const TASK_REFS: usize = 256;
        if requested.len() > TASK_REFS {
            return Err(Error::State("too many task references"));
        }
        let mut tasks = BTreeMap::new();
        for task in requested {
            let channel = self.catalog.stable_channel(task)?;
            tasks.insert(task.key(), channel);
        }
        Ok(json!({
            "embedded_api": EMBEDDED_API,
            "features": {"initially_suspended":true,"parameters":true,"guarded_edits":true,
                         "manual_control":true,"run_task":true,"repeat_date":true,"complete_when":true,
                         "retry":true,"ping":true,"diagnostics":true,"watch":true,"export":true},
            "slots": {"python": self.slots[Channel::Python as usize], "shell": self.slots[Channel::Shell as usize]},
            "limits": {"task_bytes":MAX_PAYLOAD, "run_result_bytes":RESULT_BUDGET,
                       "snapshot_rows":PAGE_SIZE, "task_refs":TASK_REFS,
                       "flows_per_batch":FLOW_BATCH_LIMIT},
            "query":{"export_bytes":crate::Export::MAX_BYTES,"detail_bytes":super::snapshot::DETAIL_LIMIT,"chunk_bytes":super::snapshot::CHUNK_SIZE,
                "groups":["definition","parameters","runtime","artifacts","service"],
                "parameter_names":256,"snapshot_rows":PAGE_SIZE,"watch_paths":super::changes::MAX_PATHS},
            "tasks": tasks,
        }))
    }

    pub(super) fn ping(&self) -> Value {
        json!({"alive":true,"running":self.engine.service().running(),"recovering":self.missing.is_some(),
            "revision":self.engine.revision(),"observation":self.observation,"epoch":self.epoch})
    }

    /// Live worker diagnostics use the numeric attempt as a seek key. No
    /// callback objects, arguments, environment or credentials are copied.
    pub(super) fn diagnostics(
        &self,
        after: u64,
        limit: usize,
        now: super::Moment,
    ) -> Result<Value, Error> {
        if !(1..=PAGE_SIZE).contains(&limit) {
            return Err(Error::State("invalid diagnostics page"));
        }
        let mut entries = self.attempts.after(after);
        let mut workers = Vec::with_capacity(limit);
        let mut cursor = after;
        for (ticket, channel, stage) in entries.by_ref().take(limit) {
            cursor = ticket.attempt;
            let wait = match stage {
                Stage::Reserved => "claim",
                Stage::Running if channel == Channel::Python => "callback",
                Stage::Running | Stage::ChildFinished => "command_exit",
                Stage::Submitted => "child",
                Stage::Uncertain | Stage::Detached => "evidence",
            };
            workers.push(json!({"path":ticket.path,"attempt":cursor,"channel":channel,
                "stage":stage,"waiting_for":wait,"cancel_requested":self.attempts.cancelled(cursor)}));
        }
        let next = entries.next().map(|_| cursor);
        Ok(json!({"service":self.ping(),"workers":workers,"next":next,
            "inflight":self.attempts.count(),"metrics":self.metrics,"pending_flows":self.rotation.len(),
            "elapsed_ms":now.elapsed_ms,"next_due_ms":self.next_due(),
            "slots":{"python":{"capacity":self.slots[0],"free":self.attempts.free(Channel::Python)},
                     "shell":{"capacity":self.slots[1],"free":self.attempts.free(Channel::Shell)}}}))
    }

    pub(super) fn status(&self) -> Result<Value, Error> {
        // Group outstanding attempts once per read. Borrow the flow names
        // only while constructing this response on the owner thread.
        let mut activity: HashMap<&str, Activity> = HashMap::new();
        let mut inflight = 0usize;
        for (ticket, _, stage) in self.attempts.active() {
            activity
                .entry(owner(&ticket.path))
                .or_default()
                .observe(stage);
            inflight += 1;
        }
        let mut flows = Vec::with_capacity(self.runs.len());
        for (path, run) in &self.runs {
            let state = self.run_phase(run, || {
                activity.get(path.as_str()).copied().unwrap_or_default()
            })?;
            flows
                .push(json!({"handle":run.handle,"state":state,"ephemeral":!run.local.is_empty()}));
        }
        Ok(
            json!({"flows":flows,"running":self.engine.service().running(),"revision":self.engine.revision(),
            "observation":self.observation,"epoch":self.epoch,"metrics":self.metrics,
            "terminal_reports":self.receipts.summary(),
            "recovering":self.missing.is_some(),"missing":self.missing,
            "pending_flows":self.rotation.len(),"inflight":inflight,
            "python_free":self.attempts.free(Channel::Python),"shell_free":self.attempts.free(Channel::Shell)}),
        )
    }

    pub(super) fn inspect(&self, path: &str) -> Result<Value, Error> {
        let node = self.engine.node(path)?;
        let command = self
            .runs
            .get(owner(path))
            .and_then(|r| r.commands.get(path))
            .map(|(attempt, receipt)| json!({"attempt":attempt,"receipt":receipt}));
        let spec = node.attributes();
        let resolution = self
            .runs
            .get(owner(path))
            .and_then(|r| r.reconciled.get(path))
            .map(|(attempt_id, _)| json!({"attempt_id":attempt_id}));
        let events: BTreeMap<_, _> = spec
            .events
            .iter()
            .map(|e| (&e.name, node.event(&e.name)))
            .collect();
        let meters: BTreeMap<_, _> = spec
            .meters
            .iter()
            .map(|m| (&m.name, node.meter(&m.name)))
            .collect();
        let limits: BTreeMap<_, _> = spec
            .limits
            .iter()
            .map(|l| (&l.name, node.runtime().current_tokens(&l.name)))
            .collect();
        let mut result = json!({"path":path,"state":node.status(),"suspended":node.suspended(),"revision":self.engine.revision(),
            "repeat":node.runtime().repeat_value(),"complete_triggered":node.runtime().complete_triggered,
            "max_tries":spec.max_tries,
            "execution":node.execution(),"command":command,"resolution":resolution,"events":events,"meters":meters,"limits":limits,"observation":self.checks.get(path)});
        if let Some(run) = self.runs.get(path) {
            result["scheduling"] = json!(run.scheduling);
            result["handle"] = json!(run.handle);
        }
        Ok(result)
    }

    pub(super) fn result(&self, handle: &Handle) -> Result<Value, Error> {
        let Ok(run) = self.validate(handle) else {
            return Ok(json!({"state":"replaced","handle":handle}));
        };
        let state = self.phase(&handle.path)?;
        let pending: Vec<_> = self
            .attempts
            .active()
            .filter(|(t, _, s)| {
                owner(&t.path) == handle.path && matches!(s, Stage::Uncertain | Stage::Detached)
            })
            .map(|(t, _, _)| {
                let id = &self.attempts.grant(t.attempt)?.attempt_id;
                Ok(json!({"path":t.path,"attempt":t.attempt,"attempt_id":id}))
            })
            .collect::<Result<_, Error>>()?;
        let failure = if state == "failed" {
            self.engine
                .nodes()
                .find(|n| {
                    n.kind().is_task()
                        && n.status() == Status::Aborted
                        && owner(n.path()) == handle.path
                })
                .map(|n| json!({"path":n.path(),"reason":n.execution().reason}))
        } else {
            None
        };
        let outputs = matches!(state, "complete" | "failed" | "cancelled").then_some(&run.outputs);
        Ok(
            json!({"handle":handle,"state":state,"failure":failure,"pending":pending,
            "outputs":outputs,"due_ms":run.due,"revision":self.engine.revision()}),
        )
    }
}
