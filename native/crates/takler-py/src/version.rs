use crate::invalid;
use pyo3::{exceptions::PyOverflowError, types::PyBytes};
use pyo3::{
    exceptions::{PyKeyError, PyValueError},
    prelude::*,
};
use takler_core::{PublicRecord, ReadVersion};
use takler_protocol::SummaryNode;
use takler_query::{PageBuilder, visible};

type Payload<'py> = (Bound<'py, PyBytes>, Vec<(String, String)>, Option<usize>);

type Incoming = (String, Vec<u8>, Option<String>);
// No private checkpoint fragments, user callbacks, or live core references.
type Plain = (String, Vec<String>, Option<String>);

pub(crate) fn record(node: SummaryNode, generation: Option<String>) -> PyResult<PublicRecord> {
    let summary = takler_query::encode_summary(&node).map_err(PyValueError::new_err)?;
    Ok(PublicRecord {
        summary: summary.into(),
        path: node.path.into(),
        node_kind: node.node_kind,
        type_id: node.type_id,
        status: serde_json::from_value(serde_json::Value::String(node.status)).map_err(invalid)?,
        suspended: node.suspended,
        attempt_id: node.attempt_id,
        submission_unknown: node.submission_unknown.unwrap_or(false),
        flow_generation: generation,
    })
}

fn records(rows: Vec<Incoming>) -> PyResult<Vec<PublicRecord>> {
    rows.into_iter()
        .map(|(path, data, generation)| {
            let node: SummaryNode = serde_json::from_slice(&data).map_err(invalid)?;
            if path != node.path {
                return Err(PyValueError::new_err("summary path mismatch"));
            }
            record(node, generation)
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
    fn new(py: Python<'_>, revision: u64, rows: Vec<Incoming>) -> PyResult<Self> {
        py.detach(|| {
            Ok(Self {
                view: ReadVersion::new(revision, records(rows)?).map_err(PyValueError::new_err)?,
            })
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

    #[pyo3(signature=(scope,depth,offset,limits))]
    fn page<'py>(
        &self,
        py: Python<'py>,
        scope: &str,
        depth: Option<usize>,
        offset: Option<usize>,
        limits: (usize, usize, usize),
    ) -> PyResult<Payload<'py>> {
        let start = self
            .view
            .position(scope)
            .ok_or_else(|| PyKeyError::new_err("scope missing"))?;
        let (page, next) = py.detach(|| -> PyResult<_> {
            let mut page = PageBuilder::new(limits.0, limits.1, limits.2);
            let mut i = offset.unwrap_or(start);
            while let Some(row) = self.view.at(i) {
                if !visible(&row.path, scope, None) {
                    break;
                }
                if visible(&row.path, scope, depth) {
                    let flow = if row.path.as_ref() == "/" {
                        None
                    } else {
                        let name =
                            &row.path[..row.path[1..].find('/').map_or(row.path.len(), |j| j + 1)];
                        let generation = self
                            .view
                            .get(name)
                            .and_then(|r| r.flow_generation.as_deref())
                            .filter(|g| !g.is_empty())
                            .ok_or_else(|| PyValueError::new_err("flow has no generation"))?;
                        Some((name, generation))
                    };
                    if !page
                        .push(&row.summary, flow)
                        .map_err(PyOverflowError::new_err)?
                    {
                        return Ok((page, Some(i)));
                    }
                }
                i += 1;
            }
            Ok((page, None))
        })?;
        Ok((PyBytes::new(py, &page.data), page.generations, next))
    }
    fn upserts<'py>(
        &self,
        py: Python<'py>,
        paths: Vec<String>,
    ) -> PyResult<Vec<(Bound<'py, PyBytes>, Option<String>)>> {
        paths
            .into_iter()
            .map(|path| {
                let row = self
                    .view
                    .get(&path)
                    .ok_or_else(|| PyKeyError::new_err("missing changed path"))?;
                let generation = if path == "/" {
                    None
                } else {
                    let name = &path[..path[1..].find('/').map_or(path.len(), |i| i + 1)];
                    Some(
                        self.view
                            .get(name)
                            .and_then(|r| r.flow_generation.clone())
                            .ok_or_else(|| PyValueError::new_err("missing flow generation"))?,
                    )
                };
                Ok((PyBytes::new(py, &row.summary), generation))
            })
            .collect()
    }
    /// Encode consecutive public-only tasks and containers as one GIL-free
    /// block. The capture adapter proves eligibility in plain_read.
    #[pyo3(signature=(scope, depth, groups, records))]
    fn monitor_rows<'py>(
        &self,
        py: Python<'py>,
        scope: &str,
        depth: Option<usize>,
        groups: Vec<String>,
        records: Vec<Plain>,
    ) -> PyResult<Bound<'py, PyBytes>> {
        use serde_json::json;
        let data = py.detach(|| -> PyResult<Vec<u8>> {
            let mut output = Vec::new();
            for (path, children, generation) in records {
                let row = self
                    .view
                    .get(&path)
                    .ok_or_else(|| PyKeyError::new_err("missing public row"))?;
                let task = row.type_id == "takler.task";
                if (!task && row.type_id != "takler.container")
                    || row.attempt_id.is_some()
                    || row.submission_unknown
                    || !visible(&path, scope, depth)
                    || children.iter().any(|child| !visible(child, scope, depth))
                {
                    return Err(PyValueError::new_err("ineligible public row"));
                }
                let (parent, name) = path
                    .rsplit_once('/')
                    .ok_or_else(|| PyValueError::new_err("invalid path"))?;
                let status = serde_json::to_value(row.status).map_err(invalid)?;
                let summary = json!([
                    name,
                    row.node_kind,
                    row.type_id,
                    status,
                    row.suspended,
                    generation,
                    null
                ]);
                let mut values = Vec::new();
                for field in &groups {
                    let group = match field.as_str() {
                        "summary" | "service" => continue,
                        "definition" => json!([null, null, null, [], null, [], [], [], []]),
                        "parameters" if task => json!([
                            [],
                            [
                                ["TASK", name, false],
                                ["TAKLER_NAME", path, false],
                                ["TAKLER_RID", null, false],
                                ["TAKLER_ATTEMPT_ID", null, false],
                                ["TAKLER_TRY_NO", 0, false]
                            ]
                        ]),
                        "parameters" => json!([[], []]),
                        "runtime" => json!([
                            null,
                            null,
                            null,
                            task.then_some(0),
                            null,
                            null,
                            null,
                            null,
                            null,
                            null,
                            [],
                            [],
                            [],
                            null,
                            status,
                            {},
                            {},
                            {},
                            {},
                            null,
                            false,
                            false
                        ]),
                        "artifacts" => json!([null, null, null, !task]),
                        _ => return Err(PyValueError::new_err("unsupported field group")),
                    };
                    values.push(group);
                }
                let parent = if parent.is_empty() { "/" } else { parent };
                serde_json::to_writer(
                    &mut output,
                    &("put", (&path, parent, &children, summary, values), (), ()),
                )
                .map_err(invalid)?;
                output.push(b'\n');
            }
            Ok(output)
        })?;
        Ok(PyBytes::new(py, &data))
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
