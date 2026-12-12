//! Private batch transport for trusted in-process Python builders. Public
//! definition input still passes through the strict host registry and schema.
use crate::exception;
use pyo3::prelude::*;
use serde::Deserialize;
use std::collections::HashSet;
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

#[pyclass(module = "takler_core_native")]
pub struct LiveCore {
    pub(super) engine: Engine,
    hooks: HashSet<NodeKey>,
    pools: Vec<String>,
    pub(super) keys: Vec<NodeKey>,
    pub(super) calls: u64,
    pub(super) input_bytes: u64,
    pub(super) output_bytes: u64,
}

impl LiveCore {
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
            engine.set_local_field(get(i)?, &name, pos, v)?;
        }
        engine.configure_service(layout.causes, layout.halted, layout.stopping)?;
        let hooks = layout
            .hooks
            .into_iter()
            .map(get)
            .collect::<Result<_, _>>()?;
        engine.audit_resources()?;
        for (owner, name, used, paths) in layout.usage {
            engine.restore_usage(owner.map(get).transpose()?, &name, used, paths)?;
        }
        engine.commit();
        Ok(Self {
            engine,
            hooks,
            keys,
            pools,
            calls: 1,
            input_bytes: bytes as u64,
            output_bytes: 0,
        })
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
            Self::from_layout(layout, raw.len(), old).map_err(exception)
        })
    }

    fn read(
        &mut self,
        py: Python<'_>,
        index: usize,
        name: &str,
        pos: usize,
    ) -> PyResult<Py<PyAny>> {
        self.calls += 1;
        let v = if index == self.keys.len() {
            let (_, pool) = self.limit(index, pos)?;
            match name {
                "limit" => serde_json::json!(self.engine.bunch_capacity(&pool).map_err(exception)?),
                "value" => serde_json::json!(self.engine.usage("/", &pool).map_err(exception)?.0),
                "node_paths" => {
                    serde_json::json!(self.engine.usage("/", &pool).map_err(exception)?.1)
                }
                _ => return Err(exception(Error::State("invalid root field"))),
            }
        } else {
            self.local_field(self.key(index)?, name, pos)
                .map_err(exception)?
        };
        self.output_bytes += v.as_str().map_or(8, str::len) as u64;
        crate::fields::python(py, v)
    }
    fn write(
        &mut self,
        index: usize,
        name: &str,
        pos: usize,
        value: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        self.calls += 1;
        if name == "value" || name == "limit" && index == self.keys.len() {
            let (owner, pool) = self.limit(index, pos)?;
            return if name == "value" {
                self.engine
                    .edit_usage(owner, &pool, "value", "", value.extract()?)
                    .map_err(exception)
            } else {
                self.engine
                    .set_capacity("/", &pool, value.extract()?)
                    .map_err(exception)
            };
        }
        let v = crate::fields::scalar(value)?;
        self.input_bytes += match &v {
            takler_core::Value::Text(s) => s.len() as u64,
            _ => 8,
        };
        self.engine
            .set_local_field(self.key(index)?, name, pos, v)
            .map_err(exception)
    }

    fn edit_limit(
        &mut self,
        index: usize,
        pos: usize,
        op: &str,
        path: &str,
        tokens: u32,
    ) -> PyResult<()> {
        self.calls += 1;
        let (owner, pool) = self.limit(index, pos)?;
        self.engine
            .edit_usage(owner, &pool, op, path, tokens)
            .map_err(exception)
    }

    fn commit(&mut self) -> Vec<(String, Vec<&'static str>, bool)> {
        self.calls += 1;
        self.engine
            .commit()
            .into_iter()
            .flat_map(|b| b.changes)
            .map(|c| {
                self.output_bytes += c.path.len() as u64;
                (
                    c.path,
                    c.fields.groups().collect(),
                    c.fields.contains(takler_core::Fields::STRUCTURE),
                )
            })
            .collect()
    }

    /// One synchronous operation. The Python call returns before hooks or
    /// journal observers can run, so no mutable borrow crosses reentry.
    #[pyo3(signature = (index, operation, flag=false, status=0, at="", real=""))]
    #[allow(clippy::too_many_arguments)]
    fn command(
        &mut self,
        py: Python<'_>,
        index: usize,
        operation: &str,
        flag: bool,
        status: u8,
        at: &str,
        real: &str,
    ) -> PyResult<Option<bool>> {
        use takler_core::{Control, Dependency};
        self.calls += 1;
        let key = self.key(index)?;
        let path = self
            .engine
            .lookup(key)
            .map_err(exception)?
            .path()
            .to_owned();
        let e = &mut self.engine;
        let status = (status != 0)
            .then(|| crate::service::status(status))
            .transpose()?;
        py.detach(|| {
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
        })
        .map_err(exception)
    }

    fn service(&self) -> (Vec<&'static str>, bool, bool) {
        use takler_core::HaltCause::*;
        let s = self.engine.service();
        (
            s.causes()
                .iter()
                .map(|cause| match cause {
                    Manual => "manual",
                    Recovery => "recovery",
                    CheckpointFailure => "checkpoint_failure",
                })
                .collect(),
            s.halted(),
            s.stopping(),
        )
    }

    fn set_service(&mut self, causes: Vec<String>, halted: bool, stopping: bool) -> PyResult<()> {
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
        self.engine
            .configure_service(causes, halted, stopping)
            .map_err(exception)
    }

    fn walk(&mut self, index: usize) -> PyResult<Walk> {
        self.calls += 1;
        let flow = self.engine.lookup(self.key(index)?).map_err(exception)?;
        Ok(Walk {
            cursor: self.engine.flow_cursor(flow.path()).map_err(exception)?,
        })
    }

    fn visit(
        &mut self,
        py: Python<'_>,
        walk: &mut Walk,
        budget: usize,
    ) -> PyResult<(usize, &'static str, String)> {
        self.calls += 1;
        let (progress, host) = py
            .detach(|| {
                self.engine
                    .visit_hosted(&mut walk.cursor, budget, |key| self.hooks.contains(&key))
            })
            .map_err(exception)?;
        let (op, path) = if let Some(key) = host {
            (
                "host",
                self.engine
                    .lookup(key)
                    .map_err(exception)?
                    .path()
                    .to_owned(),
            )
        } else {
            match progress.action {
                Slice::Yield => ("yield", String::new()),
                Slice::Done => ("done", String::new()),
                Slice::Submit(t) => ("submit", t.path),
            }
        };
        self.output_bytes += (8 + op.len() + path.len()) as u64;
        Ok((progress.visited, op, path))
    }

    fn prepare(
        &mut self,
        index: usize,
        generation: &str,
        attempt: String,
        password: String,
    ) -> PyResult<u64> {
        self.calls += 1;
        self.input_bytes += (generation.len() + attempt.len() + password.len()) as u64;
        let key = self.key(index)?;
        let ticket = self.engine.prepare_host_action(key).map_err(exception)?;
        let details = takler_core::AttemptDetails {
            attempt_id: Some(attempt),
            password: Some(takler_core::JobPassword::new(password)),
            ..Default::default()
        };
        if let Err(error) = self.engine.prepare_identity(&ticket, generation, details) {
            self.engine.cancel_preparation(&ticket).map_err(exception)?;
            return Err(exception(error));
        }
        Ok(ticket.attempt)
    }
    fn authorize(&mut self, index: usize, serial: u64) -> PyResult<()> {
        self.calls += 1;
        self.engine
            .authorize(&self.ticket(index, serial)?)
            .map_err(exception)
    }
    fn pending(&self) -> bool {
        self.engine.preparing()
    }

    fn release(&mut self, index: usize, serial: u64, rollback: bool) -> PyResult<()> {
        self.calls += 1;
        let key = self.key(index)?;
        if let Some(ticket) = self.engine.host_ticket(key).cloned()
            && (serial == ticket.attempt || serial == 0 && !self.engine.preparing())
        {
            self.engine
                .release_host_action(&ticket, rollback)
                .map_err(exception)?;
        }
        Ok(())
    }

    fn settled(&mut self, index: usize, reason: Option<String>) -> PyResult<bool> {
        self.calls += 1;
        let key = self.key(index)?;
        let Some(ticket) = self.engine.host_ticket(key).cloned() else {
            return Ok(false);
        };
        let outcome = reason.map_or(Outcome::Submitted, Outcome::NotStarted);
        self.engine.settle(&ticket, outcome).map_err(exception)?;
        Ok(true)
    }

    fn report(
        &mut self,
        index: usize,
        generation: &str,
        attempt: &str,
        kind: &str,
        detail: String,
        when: String,
    ) -> PyResult<()> {
        self.calls += 1;
        let task = self.key(index)?;
        let report = match kind {
            "init" => Report::Init { task_id: detail },
            "complete" => Report::Complete,
            "abort" => Report::Abort { reason: detail },
            _ => return Err(exception(Error::State("invalid report"))),
        };
        self.engine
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

    fn paths(&mut self) -> Vec<String> {
        self.calls += 1;
        let paths: Vec<_> = self
            .engine
            .nodes()
            .map(|node| node.path().to_owned())
            .collect();
        self.output_bytes += paths.iter().map(|p| p.len() as u64).sum::<u64>();
        paths
    }

    fn ready(&mut self, index: usize) -> PyResult<bool> {
        self.calls += 1;
        self.engine.can_reserve(self.key(index)?).map_err(exception)
    }

    fn evaluate(&mut self, index: usize, complete: bool) -> PyResult<bool> {
        self.calls += 1;
        let key = self.key(index)?;
        let path = self.engine.lookup(key).map_err(exception)?.path();
        self.engine
            .evaluate_trigger(path, complete)
            .map_err(exception)
    }

    fn counts(&self) -> (u64, u64, u64) {
        (self.calls, self.input_bytes, self.output_bytes)
    }
}
