use crate::invalid;
use pyo3::{
    exceptions::{PyKeyError, PyValueError},
    prelude::*,
};
use takler_core::{PublicRecord, ReadVersion};
use takler_protocol::SummaryNode;

type Incoming = (String, Vec<u8>, Option<String>);

fn records(rows: Vec<Incoming>) -> PyResult<Vec<PublicRecord>> {
    rows.into_iter()
        .map(|(path, data, generation)| {
            let node: SummaryNode = serde_json::from_slice(&data).map_err(invalid)?;
            node.validate().map_err(PyValueError::new_err)?;
            if path != node.path {
                return Err(PyValueError::new_err("summary path mismatch"));
            }
            Ok(PublicRecord {
                path: path.into(),
                node_kind: node.node_kind,
                type_id: node.type_id,
                status: serde_json::from_value(serde_json::Value::String(node.status))
                    .map_err(invalid)?,
                suspended: node.suspended,
                attempt_id: node.attempt_id,
                submission_unknown: node.submission_unknown.unwrap_or(false),
                flow_generation: generation,
            })
        })
        .collect()
}

#[pyclass(frozen, module = "takler_core_native")]
pub struct PublicVersion {
    pub view: ReadVersion,
}

#[pymethods]
impl PublicVersion {
    #[new]
    fn new(revision: u64, rows: Vec<Incoming>) -> PyResult<Self> {
        Ok(Self {
            view: ReadVersion::new(revision, records(rows)?).map_err(PyValueError::new_err)?,
        })
    }

    fn update(&self, revision: u64, rows: Vec<Incoming>) -> PyResult<Self> {
        Ok(Self {
            view: self
                .view
                .update(revision, records(rows)?)
                .map_err(PyValueError::new_err)?,
        })
    }
    #[getter]
    fn revision(&self) -> u64 {
        self.view.revision
    }
    #[getter]
    fn changed(&self) -> usize {
        self.view.changed
    }
    #[getter]
    fn retained(&self) -> usize {
        self.view.retained
    }
    fn state(&self, path: &str) -> PyResult<(String, bool, Option<&str>, bool)> {
        let row = self
            .view
            .get(path)
            .ok_or_else(|| PyKeyError::new_err("missing path"))?;
        Ok((
            format!("{:?}", row.status).to_ascii_lowercase(),
            row.suspended,
            row.attempt_id.as_deref(),
            row.submission_unknown,
        ))
    }
}
