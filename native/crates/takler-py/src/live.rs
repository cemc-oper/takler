//! Private batch transport for trusted in-process Python builders. Public
//! definition input still passes through the strict host registry and schema.
use crate::exception;
use pyo3::prelude::*;
use serde::Deserialize;
use std::collections::{HashMap, HashSet};
type Changes = Vec<(String, Vec<&'static str>, bool)>;
use std::sync::{Mutex, MutexGuard};
use takler_core::{
    ChildCredential, ChildIdentity, ChildMessage, Cursor, Definition, Engine, Error, NodeKey,
    Outcome, Report, Slice, Ticket,
};

#[pyclass(module = "takler_core_native")]
struct Walk {
    cursor: Cursor,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Layout {
    definition: Definition,
    #[serde(default)]
    flat: Vec<(Option<usize>, takler_core::Spec)>,
    #[serde(default)]
    pools: Vec<(String, u32)>,
    #[serde(default)]
    usage: Vec<(Option<usize>, String, u32, Vec<String>)>,
    #[serde(default)]
    previous: Vec<(usize, usize)>,
    #[serde(default)]
    fields: Vec<(usize, String, usize, takler_core::Value)>,
    #[serde(default)]
    causes: Vec<takler_core::HaltCause>,
    #[serde(default)]
    stopping: bool,
    #[serde(default)]
    halted: bool,
    #[serde(default)]
    hooks: Vec<usize>,
    deferred: Vec<(usize, bool, String)>,
}

// PyO3's exclusive borrow fails immediately when a Python observer reads a
// field while the scheduler runs without the GIL. Serialize access per Bunch.
// The detached operations take and drop their guard entirely inside detach.
// Convert Python values outside the guard so an extension can reenter safely.
#[pyclass(frozen, module = "takler_core_native")]
pub struct LiveCore(Mutex<LiveState>);

impl LiveCore {
    pub(super) fn state(&self) -> PyResult<MutexGuard<'_, LiveState>> {
        self.0
            .lock()
            .map_err(|_| exception(Error::State("core lock poisoned")))
    }
}

pub(super) struct LiveState {
    pub(super) engine: Engine,
    hooks: HashSet<NodeKey>,
    cancelling: HashMap<usize, u128>,
    settled: Vec<(usize, u64, takler_core::HostSettlement)>,
    pools: Vec<String>,
    pub(super) keys: Vec<NodeKey>,
    pub(super) calls: u64,
    pub(super) input_bytes: u64,
    pub(super) output_bytes: u64,
}

impl LiveState {
    fn from_layout(layout: Layout, bytes: usize, old: Option<&Self>) -> Result<Self, Error> {
        let mut engine = Engine::from_builder(layout.definition)?;
        if !layout.flat.is_empty() {
            engine.append_preorder(layout.flat)?;
        }
        let pools = layout.pools.iter().map(|p| p.0.clone()).collect();
        if !layout.pools.is_empty() {
            engine.set_bunch_limits(layout.pools)?;
        }
        let keys: Vec<_> = engine.preorder_keys().collect();
        for (index, complete, text) in layout.deferred {
            let key = *keys
                .get(index)
                .ok_or(Error::State("invalid expression owner"))?;
            engine.set_local_trigger(key, Some(text), complete, false)?;
        }
        let get = |i: usize| {
            keys.get(i)
                .copied()
                .ok_or(Error::State("stale node reference"))
        };
        for (i, prev) in layout.previous {
            let prev_core = old.ok_or(Error::State("missing registry"))?;
            let other = *prev_core
                .keys
                .get(prev)
                .ok_or(Error::State("stale registry"))?;
            engine.inherit_local(get(i)?, &prev_core.engine, other)?;
        }
        for (i, name, pos, v) in layout.fields {
            if old.is_none() {
                engine.import_local_field(get(i)?, &name, pos, v)?;
            } else {
                engine.set_local_field(get(i)?, &name, pos, v)?;
            }
        }
        engine.configure_service(layout.causes, layout.halted, layout.stopping)?;
        let hooks = layout
            .hooks
            .into_iter()
            .map(get)
            .collect::<Result<_, _>>()?;
        if old.is_some() {
            engine.audit_resources()?;
        }
        for (owner, name, used, paths) in layout.usage {
            engine.restore_usage(owner.map(get).transpose()?, &name, used, paths)?;
        }
        engine.finish_local_import();
        engine.commit();
        Ok(Self {
            engine,
            hooks,
            cancelling: HashMap::new(),
            settled: Vec::new(),
            keys,
            pools,
            calls: 1,
            input_bytes: bytes as u64,
            output_bytes: 0,
        })
    }

    // The volatile permit guards the target and every recursive control on its
    // ancestors. Unrelated scheduler work and authenticated attributes continue.
    fn check_control(&self, index: usize) -> PyResult<()> {
        if self.cancelling.is_empty() {
            return Ok(());
        }
        let owner = self
            .engine
            .lookup(self.key(index)?)
            .map_err(exception)?
            .path();
        for &target in self.cancelling.keys() {
            let path = self
                .engine
                .lookup(self.key(target)?)
                .map_err(exception)?
                .path();
            if path == owner
                || path
                    .strip_prefix(owner)
                    .is_some_and(|tail| tail.starts_with('/'))
            {
                return Err(exception(Error::State("cancellation pending")));
            }
        }
        Ok(())
    }

    fn limit(&self, index: usize, pos: usize) -> PyResult<(Option<NodeKey>, String)> {
        let (owner, name) = if index == self.keys.len() {
            (None, self.pools.get(pos))
        } else {
            let key = self.key(index)?;
            (
                Some(key),
                self.engine
                    .lookup(key)
                    .map_err(exception)?
                    .attributes()
                    .limits
                    .get(pos)
                    .map(|l| &l.name),
            )
        };
        Ok((
            owner,
            name.cloned()
                .ok_or_else(|| exception(Error::State("invalid limit index")))?,
        ))
    }

    fn ticket(&self, index: usize, serial: u64) -> PyResult<Ticket> {
        self.engine
            .host_ticket(self.key(index)?)
            .filter(|ticket| ticket.attempt == serial)
            .cloned()
            .ok_or_else(|| exception(Error::AttemptMismatch))
    }

    pub(super) fn key(&self, index: usize) -> PyResult<NodeKey> {
        self.keys
            .get(index)
            .copied()
            .ok_or_else(|| exception(Error::State("stale node reference")))
    }
}

#[pymethods]
impl LiveCore {
    #[new]
    #[pyo3(signature = (raw, old=None))]
    fn new(py: Python<'_>, raw: &[u8], old: Option<&Self>) -> PyResult<Self> {
        py.detach(|| {
            let layout = serde_json::from_slice(raw)
                .map_err(|_| pyo3::exceptions::PyValueError::new_err("invalid private layout"))?;
            let prior = old.map(Self::state).transpose()?;
            let state =
                LiveState::from_layout(layout, raw.len(), prior.as_deref()).map_err(exception)?;
            Ok(Self(Mutex::new(state)))
        })
    }

    /// The worker encodes just the new built-in Flow. Older handles, live
    /// attempts, reservations and cursors still name the same arena slots.
    fn append(
        &self,
        py: Python<'_>,
        raw: &[u8],
        generation: &str,
        offset: usize,
        count: usize,
    ) -> PyResult<bool> {
        py.detach(|| {
            let flow: takler_core::Spec = serde_json::from_slice(raw)
                .map_err(|_| pyo3::exceptions::PyValueError::new_err("invalid private flow"))?;
            let mut stack = vec![&flow];
            let mut size = 0;
            while let Some(node) = stack.pop() {
                size += 1;
                stack.extend(&node.children);
            }
            if size != count {
                return Err(exception(Error::State("invalid registration size")));
            }
            let s = &mut *self.state()?;
            if s.keys.len() != offset || s.engine.preparing() {
                return Err(exception(Error::State("stale registration")));
            }
            if !s
                .engine
                .load_generated(flow, generation)
                .map_err(exception)?
            {
                return Ok(false);
            }
            s.keys.extend(s.engine.preorder_keys().skip(offset));
            s.calls += 1;
            s.input_bytes += raw.len() as u64;
            Ok(true)
        })
    }

    fn audit_recovery(
        &self,
        py: Python<'_>,
        generations: std::collections::HashMap<String, String>,
        attempts: std::collections::HashMap<String, (String, String)>,
    ) -> PyResult<()> {
        py.detach(|| {
            self.state()?
                .engine
                .audit_recovery(&generations, &attempts)
                .map_err(exception)
        })
    }

    fn pin(&self, py: Python<'_>) -> PyResult<crate::fixed::Fixed> {
        py.detach(|| {
            let mut s = self.state()?;
            s.calls += 1;
            Ok(crate::fixed::Fixed {
                root: s.engine.pin_runtime().map_err(exception)?,
                pools: s.pools.clone(),
                count: s.keys.len(),
            })
        })
    }

    fn read(&self, py: Python<'_>, index: usize, name: &str, pos: usize) -> PyResult<Py<PyAny>> {
        let mut guard = self.state()?;
        let s = &mut *guard;
        s.calls += 1;
        let v = if index == s.keys.len() {
            let (_, pool) = s.limit(index, pos)?;
            match name {
                "limit" => serde_json::json!(s.engine.bunch_capacity(&pool).map_err(exception)?),
                "value" => serde_json::json!(s.engine.usage("/", &pool).map_err(exception)?.0),
                "node_paths" => {
                    serde_json::json!(s.engine.usage("/", &pool).map_err(exception)?.1)
                }
                _ => return Err(exception(Error::State("invalid root field"))),
            }
        } else {
            s.local_field(s.key(index)?, name, pos).map_err(exception)?
        };
        s.output_bytes += v.as_str().map_or(8, str::len) as u64;
        drop(guard);
        crate::fields::python(py, v)
    }
    fn write(
        &self,
        index: usize,
        name: &str,
        pos: usize,
        value: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let v = crate::fields::scalar(value)?;
        let s = &mut *self.state()?;
        s.calls += 1;
        if !s.cancelling.is_empty()
            && !(name == "suspended" && matches!(&v, takler_core::Value::Bool(true)))
        {
            if matches!(name, "value" | "limit") {
                return Err(exception(Error::State("cancellation pending")));
            }
            s.check_control(index)?;
        }
        if name == "value" || name == "limit" && index == s.keys.len() {
            let (owner, pool) = s.limit(index, pos)?;
            let tokens = match v {
                takler_core::Value::Integer(n) => u32::try_from(n).ok(),
                takler_core::Value::Unsigned(n) => u32::try_from(n).ok(),
                _ => None,
            }
            .ok_or_else(|| exception(Error::State("invalid limit value")))?;
            return if name == "value" {
                s.engine
                    .edit_usage(owner, &pool, "value", "", tokens)
                    .map_err(exception)
            } else {
                s.engine.set_capacity("/", &pool, tokens).map_err(exception)
            };
        }
        s.input_bytes += match &v {
            takler_core::Value::Text(s) => s.len() as u64,
            _ => 8,
        };
        s.engine
            .set_local_field(s.key(index)?, name, pos, v)
            .map_err(exception)
    }

    fn edit_limit(
        &self,
        index: usize,
        pos: usize,
        op: &str,
        path: &str,
        tokens: u32,
    ) -> PyResult<()> {
        let s = &mut *self.state()?;
        s.calls += 1;
        if !s.cancelling.is_empty() {
            return Err(exception(Error::State("cancellation pending")));
        }
        let (owner, pool) = s.limit(index, pos)?;
        s.engine
            .edit_usage(owner, &pool, op, path, tokens)
            .map_err(exception)
    }

    /// Return only registry positions. Path resolution and symlink ownership
    /// stay on the host. Do not assume node keys equal Python list indexes.
    fn artifact_owners(&self) -> PyResult<Vec<usize>> {
        let s = &mut *self.state()?;
        s.calls += 1;
        let mut owners = Vec::new();
        for (i, key) in s.keys.iter().copied().enumerate() {
            let runtime = s.engine.lookup(key).map_err(exception)?.runtime();
            if runtime.execution.details.as_deref().is_some_and(|d| {
                d.job_path.is_some() || d.jobout_path.is_some() || d.orvix_info_path.is_some()
            }) {
                owners.push(i);
            }
        }
        s.output_bytes += std::mem::size_of_val(owners.as_slice()) as u64;
        Ok(owners)
    }

    fn commit(&self) -> PyResult<Changes> {
        Ok(self.commit_schedule()?.0)
    }

    fn commit_schedule(&self) -> PyResult<(Changes, Vec<&'static str>)> {
        let s = &mut *self.state()?;
        s.calls += 1;
        let Some(batch) = s.engine.commit() else {
            return Ok((vec![], vec![]));
        };
        let effects = batch.scheduling;
        let scheduling = [
            (effects.state, "state"),
            (effects.definition, "definition"),
            (effects.service, "service"),
            (effects.limit_free, "limit_free"),
        ]
        .into_iter()
        .filter_map(|(on, name)| on.then_some(name))
        .collect();
        let changes = batch
            .changes
            .into_iter()
            .map(|c| {
                s.output_bytes += c.path.len() as u64;
                (
                    c.path,
                    c.fields.groups().collect(),
                    c.fields.contains(takler_core::Fields::STRUCTURE),
                )
            })
            .collect();
        Ok((changes, scheduling))
    }

    /// One synchronous operation. The Python call returns before hooks or
    /// journal observers can run, so no mutable borrow crosses reentry.
    #[pyo3(signature = (index, operation, flag=false, status=0, at="", real=""))]
    #[allow(clippy::too_many_arguments)]
    fn command(
        &self,
        py: Python<'_>,
        index: usize,
        operation: &str,
        flag: bool,
        status: u8,
        at: &str,
        real: &str,
    ) -> PyResult<Option<bool>> {
        py.detach(|| {
            let s = &mut *self.state()?;
            use takler_core::{Control, Dependency};
            s.calls += 1;
            let key = s.key(index)?;
            if !matches!(operation, "suspend" | "tick" | "dependencies") {
                s.check_control(index)?;
            }
            let path = s.engine.lookup(key).map_err(exception)?.path().to_owned();
            let e = &mut s.engine;
            let status = (status != 0)
                .then(|| crate::service::status(status))
                .transpose()?;
            (|| {
                match operation {
                    "begin" => e.begin_at(Some(&path), flag, at, real)?,
                    "tick" => e.tick(&path, at)?,
                    "reset" => e.reset_node(key, flag)?,
                    "suspend" => e.control(&path, Control::Suspend)?,
                    "resume" => e.control(&path, Control::Resume)?,
                    "status_only" => {
                        e.set_raw_status(key, status.ok_or(Error::State("missing status"))?)?
                    }
                    "status" => {
                        e.set_status(key, status.ok_or(Error::State("missing status"))?, flag)?
                    }
                    "force" => e.control(
                        &path,
                        Control::Force {
                            status: status.ok_or(Error::State("missing status"))?,
                            recursive: flag,
                        },
                    )?,
                    "dependencies" => return e.check_dependencies(key).map(Some),
                    "reconcile_limits" => e.reconcile_limits(key)?,
                    "time" | "trigger" | "all" => e.control(
                        &path,
                        Control::Free(match operation {
                            "time" => Dependency::Time,
                            "trigger" => Dependency::Trigger,
                            _ => Dependency::All,
                        }),
                    )?,
                    _ => return Err(Error::State("unknown local command")),
                }
                Ok(None)
            })()
            .map_err(exception)
        })
    }

    fn service(&self) -> PyResult<(Vec<&'static str>, bool, bool)> {
        Ok(crate::fixed::service(self.state()?.engine.service()))
    }

    fn protect_attempt(
        &self,
        index: usize,
        generation: &str,
        attempt: &str,
        permit: u128,
    ) -> PyResult<()> {
        let mut s = self.state()?;
        let node = s.engine.lookup(s.key(index)?).map_err(exception)?;
        let expected = node
            .execution()
            .details
            .as_deref()
            .and_then(|d| d.attempt_id.as_deref());
        if permit == 0
            || s.cancelling.contains_key(&index)
            || node.runtime().task_generation.as_deref() != Some(generation)
            || !takler_core::accepts_report(node.status(), true, expected, attempt)
        {
            return Err(exception(Error::AttemptMismatch));
        }
        s.cancelling.insert(index, permit);
        Ok(())
    }

    fn release_attempt(&self, index: usize, permit: u128) -> PyResult<()> {
        let mut s = self.state()?;
        if s.cancelling.get(&index) != Some(&permit) {
            return Err(exception(Error::State("cancellation pending")));
        }
        s.cancelling.remove(&index);
        Ok(())
    }

    fn protect_recovery(&self, permit: u128) -> PyResult<()> {
        self.state()?
            .engine
            .protect_recovery(permit)
            .map_err(exception)
    }

    fn resolve_missing(
        &self,
        permit: u128,
        index: usize,
        generation: &str,
        status: u8,
    ) -> PyResult<()> {
        let mut s = self.state()?;
        let key = s.key(index)?;
        s.engine
            .resolve_missing(permit, key, generation, crate::service::status(status)?)
            .map_err(exception)
    }

    fn release_recovery(&self, permit: u128) -> PyResult<()> {
        self.state()?
            .engine
            .release_recovery(permit)
            .map_err(exception)
    }

    fn set_service(&self, causes: Vec<String>, halted: bool, stopping: bool) -> PyResult<()> {
        let s = &mut *self.state()?;
        use takler_core::HaltCause::*;
        let causes = causes
            .iter()
            .map(|x| match x.as_str() {
                "manual" => Ok(Manual),
                "recovery" => Ok(Recovery),
                "checkpoint_failure" => Ok(CheckpointFailure),
                _ => Err(exception(Error::State("unknown halt cause"))),
            })
            .collect::<PyResult<_>>()?;
        s.engine
            .configure_service(causes, halted, stopping)
            .map_err(exception)
    }

    fn next_boundary(&self, index: usize) -> PyResult<Option<String>> {
        let state = self.state()?;
        state
            .engine
            .next_boundary(state.key(index)?)
            .map_err(exception)
    }

    fn walk(&self, index: usize) -> PyResult<Walk> {
        let s = &mut *self.state()?;
        s.calls += 1;
        let flow = s.engine.lookup(s.key(index)?).map_err(exception)?;
        Ok(Walk {
            cursor: s.engine.flow_cursor(flow.path()).map_err(exception)?,
        })
    }

    #[pyo3(signature = (walk, budget, shell_available=true))]
    fn visit(
        &self,
        py: Python<'_>,
        walk: &mut Walk,
        budget: usize,
        shell_available: bool,
    ) -> PyResult<(usize, &'static str, String)> {
        py.detach(|| {
            let s = &mut *self.state()?;
            s.calls += 1;
            s.engine.start_checks();
            let (progress, host) = s
                .engine
                .visit_available(
                    &mut walk.cursor,
                    budget,
                    |key| s.hooks.contains(&key),
                    shell_available,
                )
                .map_err(exception)?;
            let (op, path) = if let Some(key) = host {
                (
                    if s.hooks.contains(&key) {
                        "host"
                    } else {
                        "wait"
                    },
                    s.engine.lookup(key).map_err(exception)?.path().to_owned(),
                )
            } else {
                match progress.action {
                    Slice::Yield => ("yield", String::new()),
                    Slice::Done => ("done", String::new()),
                    Slice::Submit(t) => ("submit", t.path),
                }
            };
            s.output_bytes += (8 + op.len() + path.len()) as u64;
            Ok((progress.visited, op, path))
        })
    }

    fn observations(&self) -> PyResult<Vec<(String, &'static str, Option<bool>)>> {
        Ok(self.state()?.engine.take_checks())
    }

    fn candidate_ready(&self, index: usize) -> PyResult<bool> {
        let s = &mut *self.state()?;
        s.calls += 1;
        s.engine.start_checks();
        s.engine
            .candidate_ready(s.key(index)?, |key| s.hooks.contains(&key))
            .map_err(exception)
    }

    fn prepare_candidate(&self, index: usize) -> PyResult<()> {
        let s = &mut *self.state()?;
        s.calls += 1;
        s.check_control(index)?;
        s.engine
            .prepare_run(s.key(index)?, false)
            .map(drop)
            .map_err(exception)
    }

    fn prepare(
        &self,
        index: usize,
        generation: &str,
        attempt: String,
        password: String,
    ) -> PyResult<u64> {
        let s = &mut *self.state()?;
        s.calls += 1;
        s.input_bytes += (generation.len() + attempt.len() + password.len()) as u64;
        let key = s.key(index)?;
        s.check_control(index)?;
        let ticket = s.engine.prepare_host_action(key).map_err(exception)?;
        let details = takler_core::AttemptDetails {
            attempt_id: Some(attempt),
            password: Some(takler_core::JobPassword::new(password)),
            ..Default::default()
        };
        if let Err(error) = s.engine.prepare_identity(&ticket, generation, details) {
            s.engine.cancel_preparation(&ticket).map_err(exception)?;
            return Err(exception(error));
        }
        Ok(ticket.attempt)
    }
    fn authorize(&self, index: usize, serial: u64) -> PyResult<()> {
        let s = &mut *self.state()?;
        s.calls += 1;
        s.engine
            .authorize(&s.ticket(index, serial)?)
            .map_err(exception)
    }
    fn can_launch(&self, index: usize, generation: &str, attempt: &str) -> PyResult<bool> {
        let s = &mut *self.state()?;
        s.calls += 1;
        Ok(!s.cancelling.contains_key(&index)
            && s.engine.can_launch(s.key(index)?, generation, attempt))
    }
    fn pending(&self) -> PyResult<bool> {
        let s = &mut *self.state()?;
        Ok(s.engine.preparing())
    }

    fn release(&self, index: usize, serial: u64, rollback: bool) -> PyResult<()> {
        let s = &mut *self.state()?;
        s.calls += 1;
        let key = s.key(index)?;
        if s.settled
            .last()
            .is_some_and(|(i, n, _)| (*i, *n) == (index, serial))
        {
            let (_, _, receipt) = s.settled.pop().unwrap();
            if rollback {
                s.engine.rollback_host(receipt);
            }
        } else if let Some(ticket) = s.engine.host_ticket(key).cloned()
            && (serial == ticket.attempt || serial == 0 && !s.engine.preparing())
        {
            s.engine
                .release_host_action(&ticket, rollback)
                .map_err(exception)?;
        }
        Ok(())
    }

    fn settled(&self, index: usize, reason: Option<String>) -> PyResult<bool> {
        let s = &mut *self.state()?;
        s.calls += 1;
        let key = s.key(index)?;
        let Some(ticket) = s.engine.host_ticket(key).cloned() else {
            return Ok(false);
        };
        let outcome = reason.map_or(Outcome::Submitted, Outcome::NotStarted);
        if let Some(receipt) = s.engine.settle_host(&ticket, outcome).map_err(exception)? {
            s.settled.push((index, ticket.attempt, receipt));
        }
        Ok(true)
    }

    /// Check the currently attached attempt in one read before zombie handling.
    /// The child command itself rechecks the identity at the mutation boundary.
    fn accepts(&self, index: usize, attempt: &str) -> PyResult<bool> {
        let s = &mut *self.state()?;
        s.calls += 1;
        let n = s.engine.lookup(s.key(index)?).map_err(exception)?;
        let expected = n
            .execution()
            .details
            .as_deref()
            .and_then(|d| d.attempt_id.as_deref());
        Ok(takler_core::accepts_report(
            n.status(),
            true,
            expected,
            attempt,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature=(index, generation, attempt, kind, detail, when, permit=None))]
    fn report(
        &self,
        index: usize,
        generation: &str,
        attempt: &str,
        kind: &str,
        detail: String,
        when: String,
        permit: Option<u128>,
    ) -> PyResult<()> {
        let s = &mut *self.state()?;
        s.calls += 1;
        if kind != "init" && s.cancelling.get(&index).copied() != permit {
            return Err(exception(Error::State("cancellation pending")));
        }
        let task = s.key(index)?;
        let report = match kind {
            "init" => Report::Init { task_id: detail },
            "complete" => Report::Complete,
            "abort" => Report::Abort { reason: detail },
            _ => return Err(exception(Error::State("invalid report"))),
        };
        s.engine
            .apply_child(
                ChildIdentity {
                    task,
                    generation,
                    attempt_id: attempt,
                    credential: ChildCredential::HostAccepted,
                },
                ChildMessage::Report {
                    report,
                    when: Some(when),
                },
            )
            .map_err(exception)
    }

    #[pyo3(signature=(index, generation, attempt, target, name, meter=None))]
    fn child_attribute(
        &self,
        index: usize,
        generation: &str,
        attempt: &str,
        target: usize,
        name: &str,
        meter: Option<i64>,
    ) -> PyResult<()> {
        let s = &mut *self.state()?;
        s.calls += 1;
        let task = s.key(index)?;
        let target = s.key(target)?;
        let value = match meter {
            Some(n) => takler_core::Update::Meter(name, n),
            None => takler_core::Update::Event(name, true),
        };
        s.engine
            .apply_child(
                ChildIdentity {
                    task,
                    generation,
                    attempt_id: attempt,
                    credential: ChildCredential::HostAccepted,
                },
                ChildMessage::Attribute { target, value },
            )
            .map_err(exception)
    }

    fn paths(&self) -> PyResult<Vec<String>> {
        let s = &mut *self.state()?;
        s.calls += 1;
        let paths: Vec<_> = s
            .engine
            .nodes()
            .map(|node| node.path().to_owned())
            .collect();
        s.output_bytes += paths.iter().map(|p| p.len() as u64).sum::<u64>();
        Ok(paths)
    }

    fn ready(&self, index: usize) -> PyResult<bool> {
        let s = &mut *self.state()?;
        s.calls += 1;
        s.engine.can_reserve(s.key(index)?).map_err(exception)
    }

    fn evaluate(&self, index: usize, complete: bool) -> PyResult<bool> {
        let s = &mut *self.state()?;
        s.calls += 1;
        let key = s.key(index)?;
        let path = s.engine.lookup(key).map_err(exception)?.path();
        s.engine.evaluate_trigger(path, complete).map_err(exception)
    }

    fn counts(&self) -> PyResult<(u64, u64, u64)> {
        let s = &mut *self.state()?;
        Ok((s.calls, s.input_bytes, s.output_bytes))
    }
}
