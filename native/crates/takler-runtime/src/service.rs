//! One synchronous owner of a Bunch. All execution and transport happen
//! outside its transactions. Times are explicit for deterministic tests.

use crate::{
    Attempts, Catalog, Channel, CommandExit, CommandReceipt, Document, Grant, Handle,
    Implementation, Notice, Progress, Request, Rotation, Stage,
};
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashSet},
    sync::Arc,
};
use takler_core::{Control, Engine, Error, Fields, JobPassword, Report, RuntimeVersion, Update};

const SLICE: usize = 256;
// Even a reply of fully escaped 4096-byte paths must fit in one frame.
const FLOW_BATCH_LIMIT: usize = 1024;
const RESULT_BUDGET: usize = 4 * 1024 * 1024;
pub(crate) const RESULT_FULL: Error = Error::State("run results exceed 4 MiB");

#[derive(Clone, Copy, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct Moment {
    /// Elapsed service time, monotonically increasing.
    pub elapsed_ms: u64,
    /// Real time, used only for UTC calendar rules.
    pub utc_seconds: u64,
}

pub(crate) mod changes;
pub(crate) mod checkpoint;
pub(crate) mod history;
mod manual;
mod receipts;
mod recovery;
mod snapshot;
use snapshot::Checks;
pub use snapshot::{Export, Snapshot};
mod view;

pub struct Work {
    pub notice: Notice,
    pub grant: Grant,
    pub implementation: String,
    pub inputs: Vec<u8>,
    pub repeats: BTreeMap<String, i64>,
}

/// Counts since this owner began or recovered the run. Never used for
/// scheduling, identity checks or replay. A slice belongs to just one flow.
#[derive(Clone, Default, Serialize)]
struct Scheduling {
    slices: u64,
    passes: u64,
    finished: u64,
    visits: u64,
    observations: u64,
    limit_waits: u64,
    deferred: u64,
    staged: u64,
    manual: u64,
    inline: u64,
    claimed: u64,
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Run {
    #[serde(skip)]
    scheduling: Scheduling,
    handle: Handle,
    local: HashSet<Implementation>,
    cancelled: bool,
    suspended: bool,
    due: Option<u64>,
    outputs: BTreeMap<String, Value>,
    output_bytes: usize,
    commands: BTreeMap<String, (u64, CommandReceipt)>,
    reconciled: BTreeMap<String, (String, String)>,
}

#[derive(Clone, Default, Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Metrics {
    slices: u64,
    visits: u64,
    passes: u64,
    staged: u64,
    retries: u64,
    deferred: u64,
    ticks: u64,
}

// The decoder maps the finite scheduling vocabulary back to static strings.
type Reason = &'static str;

#[derive(Clone, Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Check {
    revision: u64,
    sequence: u64,
    elapsed_ms: u64,
    #[serde(deserialize_with = "checkpoint::reason")]
    reason: Reason,
    completion: Option<bool>,
}

pub struct Service {
    engine: Engine,
    catalog: Catalog,
    attempts: Attempts,
    receipts: receipts::Receipts,
    slots: [usize; 2],
    rotation: Rotation,
    runs: BTreeMap<String, Run>,
    last_minute: Option<u64>,
    metrics: Metrics,
    epoch: u64,
    observation: u64,
    checks: Checks,
    pub(crate) recent: Option<changes::Recent>,
    missing: Option<BTreeMap<String, Channel>>,
    recovery: recovery::Ledger,
}

fn owner(path: &str) -> &str {
    path.strip_prefix('/')
        .and_then(|p| p.find('/'))
        .map_or(path, |i| &path[..i + 1])
}

impl Service {
    pub fn new(python_slots: usize, shell_slots: usize) -> Result<Self, Error> {
        let definition = serde_json::from_value(json!({
            "kind":"takler.definition", "schema_version":1,
            "root":{"type_id":"takler.bunch","name":"","flows":[]}
        }))
        .expect("static empty definition");
        let mut engine = Engine::new(definition)?;
        engine.manage_subtrees();
        Ok(Self {
            engine,
            catalog: Catalog::default(),
            attempts: Attempts::new(python_slots, shell_slots)?,
            receipts: receipts::Receipts::default(),
            slots: [python_slots, shell_slots],
            rotation: Rotation::default(),
            runs: BTreeMap::new(),
            last_minute: None,
            metrics: Metrics::default(),
            epoch: 1,
            observation: 0,
            checks: Checks::default(),
            recent: None,
            missing: None,
            recovery: recovery::Ledger::default(),
        })
    }

    pub fn register(
        &mut self,
        implementation: Implementation,
        channel: Channel,
        ephemeral: bool,
    ) -> Result<(), Error> {
        if self.slots[channel as usize] == 0 {
            return Err(Error::State("executor has no configured slots"));
        }
        if let Some(missing) = &mut self.missing {
            let name = implementation.key();
            if ephemeral
                || missing
                    .get(&name)
                    .is_some_and(|expected| *expected != channel)
            {
                return Err(Error::State("incompatible recovery registration"));
            }
            self.catalog.register(implementation, channel, false)?;
            missing.remove(&name);
            return Ok(());
        }
        self.catalog.register(implementation, channel, ephemeral)
    }

    /// A successful replacement already required an idle flow. A failed
    /// load never changes the set of live implementation references.
    pub(crate) fn prune_tasks(&mut self, pinned: &[Implementation]) -> Vec<String> {
        let mut keep: HashSet<_> = pinned.iter().collect();
        for run in self.runs.values() {
            keep.extend(run.local.iter());
        }
        self.catalog.prune(&keep)
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    pub fn pin(&mut self) -> Result<Arc<RuntimeVersion>, Error> {
        self.engine.pin_runtime()
    }

    pub fn busy(&self) -> bool {
        self.attempts.active().next().is_some()
    }

    pub fn pending(&self) -> bool {
        !self.rotation.is_empty()
    }

    pub fn cancellation_requested(&self, id: u64) -> bool {
        self.attempts.cancelled(id)
    }

    pub fn next_due(&self) -> Option<u64> {
        if !self.engine.service().running() {
            return None;
        }
        self.runs.values().filter_map(|run| run.due).min()
    }

    /// Publish only after successful settlement. Runtime-only transitions
    /// (e.g. a command slot release) also wake clients observing a run.
    fn publish(&mut self, capacity: bool, changed: bool) -> Result<(), Error> {
        for effect in self.engine.take_subtree_effects() {
            use takler_core::SubtreeEffect;
            match effect {
                SubtreeEffect::Completed(path) => self.clear_branch(&path, false)?,
                SubtreeEffect::Repeated(path) => self.clear_branch(&path, true)?,
            }
        }
        let batch = self.engine.commit();
        if let Some(ref batch) = batch {
            if let Some(recent) = &mut self.recent {
                for change in &batch.changes {
                    recent.add(&change.path, Some(change.fields));
                }
            }
            // The last dependency check belongs to this node's current
            // status and attempt. Never carry it through a suspend/resume
            // pair. A write elsewhere does not recheck this node.
            for change in &batch.changes {
                if change.fields.contains(Fields::SUMMARY) {
                    self.checks.remove(&change.path);
                }
            }
        }
        if batch.is_some() || changed || capacity {
            self.epoch += 1;
        }
        if !self.engine.service().running() {
            self.rotation = Rotation::default();
        } else if capacity
            || batch.is_some_and(|b| {
                let s = b.scheduling;
                s.state || s.service || s.definition || s.limit_free
            })
        {
            self.rotation.request(&self.engine)?;
        }
        Ok(())
    }

    fn validate(&self, expected: &Handle) -> Result<&Run, Error> {
        self.runs
            .get(&expected.path)
            .filter(|run| run.handle == *expected)
            .ok_or(Error::State("stale definition or run"))
    }

    fn validate_target(&self, path: &str, expected: &Handle) -> Result<&Run, Error> {
        if owner(path) != expected.path {
            return Err(Error::State("target outside expected flow"));
        }
        self.validate(expected)
    }

    fn require_idle(&self, selected: impl Fn(&str) -> bool) -> Result<(), Error> {
        if self
            .attempts
            .active()
            .any(|(t, _, _)| selected(owner(&t.path)))
        {
            return Err(Error::State("outstanding attempt"));
        }
        Ok(())
    }

    fn check_batch(size: usize) -> Result<(), Error> {
        if size == 0 || size > FLOW_BATCH_LIMIT {
            return Err(Error::State("invalid flow batch size"));
        }
        Ok(())
    }

    fn load(
        &mut self,
        doc: Document,
        replace: Option<Handle>,
        local: bool,
    ) -> Result<Value, Error> {
        let compiled = self.catalog.compile(doc, local)?;
        let path = format!("/{}", compiled.flow.name);
        if let Some(old) = replace {
            self.validate(&old)?;
            if old.path != path {
                return Err(Error::State("replacement name mismatch"));
            }
            self.require_idle(|p| p == path)?;
            self.engine.attach(compiled.flow)?;
            self.checks.clear_flows(|p| p == path);
        } else {
            self.engine.load(compiled.flow)?;
        }
        Ok(self.install_run(path, compiled.local))
    }

    fn load_many(&mut self, documents: Vec<Document>, local: bool) -> Result<Value, Error> {
        Self::check_batch(documents.len())?;
        let mut flows = Vec::with_capacity(documents.len());
        let mut runs = Vec::with_capacity(documents.len());
        for doc in documents {
            let compiled = self.catalog.compile(doc, local)?;
            runs.push((format!("/{}", compiled.flow.name), compiled.local));
            flows.push(compiled.flow);
        }
        // The core indexes every root before binding cross-flow references.
        // No service handles are installed until the entire suffix is valid.
        self.engine.load_many(flows)?;
        Ok(Value::Array(
            runs.into_iter()
                .map(|(path, tasks)| self.install_run(path, tasks))
                .collect(),
        ))
    }

    fn install_run(&mut self, path: String, local: HashSet<Implementation>) -> Value {
        let root = self.engine.node(&path).expect("loaded flow is indexed");
        let handle = Handle {
            path: path.clone(),
            generation: format!("{}-{}", self.attempts.instance(), root.generation()),
            run: 0,
        };
        self.runs.insert(
            path,
            Run {
                scheduling: Scheduling::default(),
                handle: handle.clone(),
                local,
                cancelled: false,
                // This is the manual flag. A delay may independently hold the
                // root suspended until its deadline.
                suspended: root.suspended(),
                due: None,
                outputs: BTreeMap::new(),
                output_bytes: 0,
                commands: BTreeMap::new(),
                reconciled: BTreeMap::new(),
            },
        );
        json!(handle)
    }

    fn begin(
        &mut self,
        definitions: &mut [Handle],
        delay: u64,
        force: bool,
        now: Moment,
    ) -> Result<(), Error> {
        Self::check_batch(definitions.len())?;
        let mut paths = Vec::with_capacity(definitions.len());
        for definition in definitions.iter() {
            self.validate(definition)?;
            if definition.run == u64::MAX {
                return Err(Error::State("run counter exhausted"));
            }
            paths.push(definition.path.as_str());
        }
        // Group membership is reused across active attempts and old checks.
        // Neither table should be scanned once per flow in a large start.
        let selected: HashSet<_> = paths.iter().copied().collect();
        self.require_idle(|p| selected.contains(p))?;
        let due = now
            .elapsed_ms
            .checked_add(delay)
            .ok_or(Error::State("delay out of range"))?;
        self.engine.begin_flows(&paths, force)?;
        if definitions.iter().any(|h| h.run != 0) {
            self.checks.clear_flows(|p| selected.contains(p));
            if let Some(recent) = &mut self.recent {
                for path in &paths {
                    recent.add(path, Some(Fields::STRUCTURE));
                }
            }
        }
        // The core has validated every root and the recovery guard. No
        // command or dispatch can intervene before the single publication.
        for definition in definitions {
            let path = &definition.path;
            let run = self.runs.get_mut(path).unwrap();
            definition.run += 1;
            run.handle.run = definition.run;
            run.scheduling = Scheduling::default();
            run.due = (delay != 0).then_some(due);
            run.cancelled = false;
            run.outputs.clear();
            run.output_bytes = 0;
            run.commands.clear();
            run.reconciled.clear();
            self.engine.control(
                path,
                if run.suspended || delay != 0 {
                    Control::Suspend
                } else {
                    Control::Resume
                },
            )?;
            Self::calendar(&mut self.engine, path, now)?;
        }
        Ok(())
    }

    fn suspend(&mut self, path: &str, value: bool) -> Result<(), Error> {
        if let Some(run) = self.runs.get_mut(path) {
            if run.cancelled && !value {
                return Err(Error::State("cancelled run"));
            }
            run.suspended = value;
            if run.due.is_some() {
                return Ok(());
            }
        }
        self.engine.control(
            path,
            if value {
                Control::Suspend
            } else {
                Control::Resume
            },
        )
    }

    fn cancel(&mut self, handle: Handle) -> Result<(), Error> {
        self.validate(&handle)?;
        if handle.run == 0 {
            return Err(Error::State("run not begun"));
        }
        let path = &handle.path;
        if matches!(self.phase(path)?, "complete" | "failed" | "cancelled") {
            return Err(Error::State("run is terminal"));
        }
        self.engine.control(path, Control::Suspend)?;
        let run = self.runs.get_mut(path).unwrap();
        run.cancelled = true;
        run.due = None;
        let ids: Vec<_> = self
            .attempts
            .active()
            .filter(|(t, _, s)| owner(&t.path) == path && *s != Stage::ChildFinished)
            .map(|(t, _, _)| t.attempt)
            .collect();
        for id in ids {
            self.attempts.request_cancel(id)?;
        }
        Ok(())
    }

    /// Local and network commands go through this same validation and commit.
    pub fn command(&mut self, request: Request, local: bool, now: Moment) -> Result<Value, Error> {
        use Request::*;
        if self.missing.is_some()
            && !matches!(
                request,
                Capabilities { .. }
                    | Status {}
                    | Ping {}
                    | Diagnostics { .. }
                    | Inspect { .. }
                    | GetParameter { .. }
                    | Result { .. }
                    | Reconcile { .. }
                    | RecoveryCapabilities {}
                    | RecoveryInspect { .. }
                    | RecoveryOperation { .. }
                    | RecoveryApply { .. }
                    | RecoveryDelivered { .. }
                    | FinishRecovery { .. }
            )
        {
            return Err(Error::State("recovery pending"));
        }
        // Check the owning flow in the same turn as the edit. An unscoped
        // path deliberately refers to whichever definition is current.
        if let Some((path, expected)) = request.guarded_target() {
            self.validate_target(path, expected)?;
        }
        // Attribute changes are fully reflected in the core journal. Repeating
        // a value needs neither a new observation epoch nor another scan.
        let attribute = matches!(
            request,
            SetEvent { .. } | SetMeter { .. } | SetParameter { .. }
        );
        let answer = match request {
            Checkpoint {} => return Err(Error::State("checkpoint requires a durable owner")),
            RecoveryCapabilities {} => return self.recovery_capabilities(local),
            RecoveryInspect {
                start,
                limit,
                manifest,
            } => return self.recovery_inspect(local, start, limit, manifest),
            OpenWatch { .. } | Watch { .. } | CloseWatch { .. } => {
                return Err(Error::State("watch requires the threaded runtime"));
            }
            OpenExport { .. }
            | ExportChunk { .. }
            | CancelExport { .. }
            | OpenSnapshot { .. }
            | SnapshotDetail { .. }
            | SnapshotPage { .. }
            | CloseSnapshot { .. } => {
                return Err(Error::State("snapshot leases require the threaded runtime"));
            }
            RunTask { .. } => {
                return Err(Error::State("run_task requires a dispatch receiver"));
            }
            RecoveryOperation { operation } => return self.recovery_operation(local, &operation),
            RecoveryApply { change } => return self.recovery_apply(local, *change, now),
            RecoveryDelivered { operation } => return self.recovery_delivered(local, &operation),
            FinishRecovery { confirmation } => self.finish_recovery(local, confirmation, now)?,
            Capabilities { tasks } => return self.capabilities(&tasks),
            Status {} => return self.status(),
            Ping {} => return Ok(self.ping()),
            Diagnostics { after, limit } => return self.diagnostics(after, limit, now),
            Inspect { path } => return self.inspect(&path),
            GetParameter {
                path,
                name,
                inherit,
                ..
            } => {
                let key = self.engine.key(&path)?;
                return Ok(json!(self.engine.user_parameter(key, &name, inherit)?));
            }
            SetParameter {
                path, name, value, ..
            } => {
                let key = self.engine.key(&path)?;
                self.engine.set_user_parameter(key, &name, value)?;
                Value::Null
            }
            Result { run } => return self.result(&run),
            Load { document, replace } => self.load(*document, replace, local)?,
            LoadMany { documents } => self.load_many(documents, local)?,
            Begin {
                mut definition,
                delay_ms,
                force,
            } => {
                self.begin(std::slice::from_mut(&mut definition), delay_ms, force, now)?;
                json!(definition)
            }
            BeginMany {
                mut definitions,
                delay_ms,
                force,
            } => {
                self.begin(&mut definitions, delay_ms, force, now)?;
                json!(definitions)
            }
            Cancel { run } => {
                self.cancel(run)?;
                Value::Null
            }
            Reconcile {
                run,
                attempt,
                attempt_id,
                evidence,
                outcome,
            } => {
                if !local {
                    return Err(Error::State("reconciliation requires the local owner"));
                }
                let target = self.target(run, attempt, attempt_id)?;
                return self.reconcile(target, evidence, outcome, now);
            }
            Suspend { path, .. } => {
                self.suspend(&path, true)?;
                Value::Null
            }
            Resume { path, .. } => {
                self.suspend(&path, false)?;
                Value::Null
            }
            SetEvent {
                path, name, value, ..
            } => {
                self.engine
                    .write_attribute(self.engine.key(&path)?, Update::Event(&name, value))?;
                Value::Null
            }
            SetMeter {
                path, name, value, ..
            } => {
                self.engine
                    .write_attribute(self.engine.key(&path)?, Update::Meter(&name, value))?;
                Value::Null
            }
            Requeue { path, expected } => {
                return self.manual_control(&path, &expected, Control::Requeue);
            }
            FreeDep {
                path,
                expected,
                dependency,
            } => {
                return self.manual_control(&path, &expected, Control::Free(dependency));
            }
            Force {
                path,
                expected,
                state,
                recursive,
            } => {
                return self.manual_control(
                    &path,
                    &expected,
                    Control::Force {
                        status: state,
                        recursive,
                    },
                );
            }
            Halt {} => {
                self.engine.halt(true);
                Value::Null
            }
            Restart {} => {
                self.engine.halt(false);
                self.last_minute = None;
                self.tick(now)?;
                Value::Null
            }
        };
        self.publish(false, !attribute)?;
        Ok(answer)
    }

    fn calendar(engine: &mut Engine, path: &str, now: Moment) -> Result<(), Error> {
        let minute = (now.utc_seconds / 60 % 1440) as u16;
        engine.update_calendar(path, minute / 60, minute % 60)
    }

    pub fn tick(&mut self, now: Moment) -> Result<(), Error> {
        if !self.engine.service().running() {
            return Ok(());
        }
        let minute = now.utc_seconds / 60;
        let new_minute = self.last_minute != Some(minute);
        let mut changed = false;
        for (path, run) in &mut self.runs {
            if run.due.is_some_and(|due| due <= now.elapsed_ms) {
                run.due = None;
                changed = true;
                if !run.suspended {
                    self.engine.control(path, Control::Resume)?;
                }
            }
            if run.handle.run != 0 && new_minute {
                Self::calendar(&mut self.engine, path, now)?;
            }
        }
        if new_minute {
            self.metrics.ticks += 1;
            self.last_minute = Some(minute);
        }
        self.publish(false, changed)
    }
}

impl Service {
    /// Process at most one bounded turn. The caller must deliver each notice
    /// to its own channel. No cursor or preparation escapes into a worker.
    pub fn advance(&mut self, now: Moment) -> Result<Vec<Notice>, Error> {
        let Some(flow) = self.rotation.next_flow() else {
            return Ok(vec![]);
        };
        self.engine.start_checks();
        let slice = self
            .rotation
            .advance(&mut self.engine, SLICE, &mut self.attempts);
        let checks = self.engine.take_checks();
        let stats = match slice {
            Ok(Some(stats)) => stats,
            Ok(None) => return Ok(vec![]),
            Err(e) => {
                // An error after earlier staging must not strand invisible
                // reservations or execute the staged work on a later restart.
                self.engine.halt(true);
                for notice in self.attempts.take_staged() {
                    self.attempts.launch(&mut self.engine, notice)?;
                }
                self.publish(false, true)?;
                return Err(e);
            }
        };
        self.metrics.slices += 1;
        self.metrics.visits += stats.visited as u64;
        self.metrics.staged += stats.staged as u64;
        self.metrics.deferred += stats.deferred as u64;
        self.metrics.passes += u64::from(stats.started_pass);
        self.publish(false, stats.finished_pass || !checks.is_empty())?;
        let path = self.engine.lookup(flow)?.path();
        let counts = &mut self.runs.get_mut(path).expect("scheduled flow").scheduling;
        counts.slices += 1;
        counts.passes += u64::from(stats.started_pass);
        counts.finished += u64::from(stats.finished_pass);
        counts.visits += stats.visited as u64;
        counts.observations += checks.len() as u64;
        counts.deferred += stats.deferred as u64;
        counts.staged += stats.staged as u64;
        // Keep the last facts returned by the core. An unchecked descendant
        // does not inherit an ancestor's observation or a fabricated timestamp.
        if !checks.is_empty() {
            self.observation += 1;
            for (path, reason, completion) in checks {
                counts.limit_waits += u64::from(reason == "limit");
                if let Some(recent) = &mut self.recent {
                    recent.add(&path, None)
                }
                self.checks.insert(
                    path,
                    Check {
                        revision: self.engine.revision(),
                        sequence: self.observation,
                        elapsed_ms: now.elapsed_ms,
                        reason,
                        completion,
                    },
                );
            }
        }
        let notices = self.attempts.take_staged();
        counts.inline += (stats.staged - notices.len()) as u64;
        Ok(notices)
    }

    pub fn launch(&mut self, notice: Notice) -> Result<Option<Work>, Error> {
        let grant = self.attempts.launch(&mut self.engine, notice)?;
        self.publish(grant.is_none(), true)?;
        let Some(grant) = grant else {
            return Ok(None);
        };
        let spec = self.engine.node(&grant.ticket.path)?.attributes();
        let (implementation, inputs) = match notice.channel {
            Channel::Python => {
                let ext = spec
                    .extension
                    .as_ref()
                    .ok_or(Error::State("missing Python implementation"))?;
                (ext.type_id.clone(), ext.data.clone())
            }
            Channel::Shell => (
                spec.script_path
                    .clone()
                    .ok_or(Error::State("missing command template"))?,
                vec![],
            ),
        };
        let mut repeats = BTreeMap::new();
        let mut current = Some(self.engine.node(&grant.ticket.path)?);
        while let Some(at) = current {
            if let Some(repeat) = &at.attributes().repeat
                && let Some(value) = at.runtime().repeat_value()
            {
                repeats.entry(repeat.name.clone()).or_insert(value);
            }
            current = self.engine.parent(at.path())?;
        }
        self.runs
            .get_mut(owner(&grant.ticket.path))
            .expect("claimed flow")
            .scheduling
            .claimed += 1;
        Ok(Some(Work {
            notice,
            grant,
            implementation,
            inputs,
            repeats,
        }))
    }

    pub fn command_exit(&mut self, notice: Notice, exit: CommandExit) -> Result<(), Error> {
        self.command_receipt(notice, exit.into())
    }

    fn retry(&mut self, path: &str, id: u64) -> Result<bool, Error> {
        if self.missing.is_none()
            && !self.runs[owner(path)].cancelled
            && self.attempts.stage_of(id).is_none()
            && self.engine.retry_failed(path, id)?
        {
            self.clear_branch(path, true)?;
            self.metrics.retries += 1;
            return Ok(true);
        }
        Ok(false)
    }

    pub fn command_receipt(
        &mut self,
        notice: Notice,
        receipt: CommandReceipt,
    ) -> Result<(), Error> {
        let path = self.attempts.path(notice.attempt)?.to_owned();
        let can_retry = matches!(receipt.outcome, CommandExit::NotStarted)
            || self.attempts.stage_of(notice.attempt) == Some(Stage::ChildFinished);
        self.attempts
            .command_exit(&mut self.engine, notice, receipt.outcome)?;
        // Keep the latest command per path and run, including the case
        // where a business result reached the owner before command exit.
        if !can_retry || !self.retry(&path, notice.attempt)? {
            let run = self
                .runs
                .get_mut(owner(&path))
                .ok_or(Error::AttemptMismatch)?;
            run.commands.insert(path, (notice.attempt, receipt));
        }
        self.publish(true, true)
    }

    pub fn progress(
        &mut self,
        id: u64,
        password: &JobPassword,
        message: Progress,
    ) -> Result<(), Error> {
        message.validate()?;
        let receipt = self.receipts.check(id, password, &message)?;
        let completed = matches!(message, Progress::Complete { .. });
        let attribute = matches!(message, Progress::Event { .. } | Progress::Meter { .. });
        let before = self.attempts.free(Channel::Python);
        let attempts = &mut self.attempts;
        let engine = &mut self.engine;
        match message {
            Progress::Init { task_id } => {
                attempts.report(engine, id, password, Report::Init { task_id })?
            }
            Progress::InvalidInput { reason } | Progress::InvalidResult { reason } => {
                let path = attempts.path(id)?;
                if engine.node(path)?.kind() != takler_core::Kind::Task {
                    return Err(Error::AttemptMismatch);
                }
                attempts.report(engine, id, password, Report::Abort { reason })?;
            }
            Progress::Abort { reason } => {
                // A local reconciliation or late report after loss settles the
                // original grant only. Any new execution needs an explicit edit.
                let path = matches!(
                    attempts.stage_of(id),
                    Some(Stage::Running | Stage::Submitted)
                )
                .then(|| attempts.path(id).map(str::to_owned))
                .transpose()?;
                attempts.report(engine, id, password, Report::Abort { reason })?;
                if let Some(path) = path {
                    self.retry(&path, id)?;
                }
            }
            Progress::Complete { result } => {
                let path = attempts.path(id)?.to_owned();
                let run = self
                    .runs
                    .get_mut(owner(&path))
                    .ok_or(Error::AttemptMismatch)?;
                let bytes = Run::output_size(&path, &result);
                if run.output_bytes + bytes > RESULT_BUDGET {
                    // The report has not been applied. Only its owner may
                    // learn the run's result budget is exhausted.
                    attempts.verify_report(engine, id, password)?;
                    return Err(RESULT_FULL);
                }
                attempts.report(engine, id, password, Report::Complete)?;
                if !result.is_null() {
                    run.output_bytes += bytes;
                    run.outputs.insert(path, result);
                }
            }
            Progress::Event { name, value } => {
                attempts.update(engine, id, password, Update::Event(&name, value))?
            }
            Progress::Meter { name, value } => {
                attempts.update(engine, id, password, Update::Meter(&name, value))?
            }
        }
        if let Some(receipt) = receipt {
            self.recovery.observe_terminal(id, completed);
            self.receipts.accepted(id, receipt);
        }
        self.publish(before != self.attempts.free(Channel::Python), !attribute)
    }
}
