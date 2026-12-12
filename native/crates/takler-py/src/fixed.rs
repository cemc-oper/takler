//! A private, read-only handle used only while projecting a writer transaction.
//! Never expose credentials to the query layer or lend it a LiveCore.
use crate::{exception, fields};
use pyo3::prelude::*;
use serde_json::{Value, json};
use std::sync::Arc;
use takler_core::{Error, RuntimeVersion, ServiceState};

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

#[pymethods]
impl Fixed {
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
