//! A private, read-only handle used only while projecting a writer transaction.
//! Never expose credentials to the query layer or lend it a LiveCore.
use crate::{
    exception, fields,
    version::{PublicVersion, record},
};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use serde_json::{Value, json};
use std::sync::Arc;
use takler_core::{Error, RuntimeVersion, ServiceState};
use takler_core::{FrozenNode, Kind, ReadVersion};
use takler_protocol::SummaryNode;

pub(super) fn service(state: &ServiceState) -> (Vec<&'static str>, bool, bool) {
    use takler_core::HaltCause::*;
    (
        state
            .causes()
            .iter()
            .map(|cause| match cause {
                Manual => "manual",
                Recovery => "recovery",
                CheckpointFailure => "checkpoint_failure",
            })
            .collect(),
        state.halted(),
        state.stopping(),
    )
}

#[pyclass(frozen, module = "takler_core_native")]
pub(super) struct Fixed {
    pub root: Arc<RuntimeVersion>,
    pub pools: Vec<String>,
    pub count: usize,
}

impl Fixed {
    fn public_rows(&self, labels: Vec<Label>) -> PyResult<Vec<takler_core::PublicRecord>> {
        let mut rows = Vec::with_capacity(labels.len());
        for (path, type_id, root) in labels {
            if path == "/" {
                let raw = root.ok_or_else(|| PyValueError::new_err("missing root"))?;
                let node: SummaryNode = serde_json::from_slice(&raw).map_err(crate::invalid)?;
                if node.path != path || node.node_kind != "bunch" || node.type_id != type_id {
                    return Err(PyValueError::new_err("invalid root"));
                }
                rows.push(record(node, None)?);
            } else {
                if root.is_some() {
                    return Err(PyValueError::new_err("unexpected host summary"));
                }
                let row = self
                    .root
                    .node(&path)
                    .ok_or_else(|| PyValueError::new_err("unbound summary path"))?;
                let generation = row
                    .runtime
                    .flow_state
                    .as_ref()
                    .and_then(|f| f.definition_generation.clone());
                rows.push(record(summary(row, type_id), generation)?);
            }
        }
        Ok(rows)
    }

    fn field(&self, index: usize, name: &str, pos: usize) -> Result<Value, Error> {
        let invalid = || Error::State("invalid fixed field");
        if index == self.count {
            let pool = self.pools.get(pos).ok_or_else(invalid)?;
            let (capacity, used, paths) = self.root.pool(None, pool)?;
            return Ok(match name {
                "limit" => json!(capacity),
                "value" => json!(used),
                "node_paths" => json!(paths),
                _ => return Err(invalid()),
            });
        }
        let row = self.root.node_at(index).ok_or_else(invalid)?;
        if name == "node_paths" {
            let pool = row.spec.limits.get(pos).ok_or_else(invalid)?;
            return Ok(json!(self.root.pool(Some(&row.path), &pool.name)?.2));
        }
        fields::field(&row.spec, &row.runtime, name, pos)
    }
}

/// Python supplies only registry labels and the root (which has no arena slot).
/// All scheduling fields and flow generations come from the same committed pin.
type Label = (String, String, Option<Vec<u8>>);

pub(super) fn summary(row: &FrozenNode, type_id: String) -> SummaryNode {
    let runtime = &row.runtime;
    let attempt_id = runtime
        .execution
        .details
        .as_ref()
        .and_then(|d| d.attempt_id.clone());
    let unknown = attempt_id.is_some() && runtime.execution.unknown.is_some();
    SummaryNode {
        path: row.path.to_string(),
        node_kind: match row.spec.type_id {
            Kind::Task | Kind::Shell => "task",
            Kind::Flow => "flow",
            Kind::Container => "container",
            Kind::Bunch => "bunch",
        }
        .into(),
        type_id,
        status: format!("{:?}", runtime.status).to_ascii_lowercase(),
        suspended: runtime.suspended,
        attempt_id,
        submission_unknown: unknown.then_some(true),
    }
}

#[pymethods]
impl Fixed {
    #[pyo3(signature=(index,path,plain,calendar=None,script=None))]
    fn capture<'py>(
        &self,
        py: Python<'py>,
        index: usize,
        path: &str,
        plain: bool,
        calendar: Option<&[u8]>,
        script: Option<&str>,
    ) -> PyResult<crate::checkpoint::Fragments<'py>> {
        self.fragments(py, index, path, calendar, script, plain)
    }

    #[pyo3(signature = (revision, labels, previous=None))]
    fn public(
        &self,
        py: Python<'_>,
        revision: u64,
        labels: Vec<Label>,
        previous: Option<&PublicVersion>,
    ) -> PyResult<PublicVersion> {
        py.detach(|| {
            let rows = self.public_rows(labels)?;
            let view = match previous {
                None => ReadVersion::new(revision, rows),
                Some(prior) => prior.view.update(revision, rows),
            }
            .map_err(PyValueError::new_err)?;
            Ok(PublicVersion { view })
        })
    }

    /// Project an isolated suffix without exporting old host labels.
    fn append_public(
        &self,
        py: Python<'_>,
        revision: u64,
        labels: Vec<Label>,
        previous: &PublicVersion,
    ) -> PyResult<PublicVersion> {
        py.detach(|| {
            let first = self
                .count
                .checked_sub(labels.len().saturating_sub(1))
                .ok_or_else(|| PyValueError::new_err("invalid suffix size"))?;
            for (i, (path, _, _)) in labels.iter().skip(1).enumerate() {
                if self
                    .root
                    .node_at(first + i)
                    .is_none_or(|n| n.path.as_ref() != path)
                {
                    return Err(PyValueError::new_err("invalid suffix order"));
                }
            }
            let rows = self.public_rows(labels)?;
            let view = previous
                .view
                .append_flow(revision, rows, self.count + 1)
                .map_err(PyValueError::new_err)?;
            Ok(PublicVersion { view })
        })
    }

    #[getter]
    fn revision(&self) -> u64 {
        self.root.revision
    }

    fn service(&self) -> (Vec<&'static str>, bool, bool) {
        service(&self.root.service)
    }

    fn read(&self, py: Python<'_>, index: usize, name: &str, pos: usize) -> PyResult<Py<PyAny>> {
        fields::python(py, self.field(index, name, pos).map_err(exception)?)
    }
}
