//! Optional client summary receiver. No GIL release, worker pool, unchecked model construction,
//! process-global view, or deferred validation. Python remains the header oracle.
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList, PyString, PyTuple};
use serde_json::Value;
use takler_query::{Assembly, AssemblyError as Problem, SummaryNode, decode_page};

pyo3::create_exception!(takler_core_native.summary, Fallback, PyValueError);
pyo3::create_exception!(takler_core_native.summary, AssemblyError, PyValueError);
pyo3::create_exception!(takler_core_native.summary, BudgetError, PyValueError);

fn fallback() -> PyErr {
    Fallback::new_err("use original decoder")
}
fn assembly_error(error: Problem) -> PyErr {
    match error {
        Problem::Invalid(message) => AssemblyError::new_err(message),
        Problem::Budget => BudgetError::new_err("query view memory budget exceeded"),
    }
}

fn from_model(v: &Bound<'_, PyAny>) -> PyResult<SummaryNode> {
    Ok(SummaryNode {
        path: v.getattr("path")?.extract()?,
        node_kind: v.getattr("node_kind")?.extract()?,
        type_id: v.getattr("type_id")?.extract()?,
        status: v.getattr("status")?.extract()?,
        suspended: v.getattr("suspended")?.extract()?,
        attempt_id: v.getattr("attempt_id")?.extract()?,
        submission_unknown: v.getattr("submission_unknown")?.extract()?,
    })
}

fn to_py<'py>(py: Python<'py>, v: &Value) -> PyResult<Bound<'py, PyAny>> {
    Ok(match v {
        Value::Null => py.None().into_bound(py),
        Value::Bool(b) => b.into_pyobject(py)?.to_owned().into_any(),
        Value::String(s) => s.into_pyobject(py)?.into_any(),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                i.into_pyobject(py)?.into_any()
            } else if let Some(i) = n.as_u64() {
                i.into_pyobject(py)?.into_any()
            } else {
                n.as_f64()
                    .ok_or_else(fallback)?
                    .into_pyobject(py)?
                    .into_any()
            }
        }
        Value::Array(a) => {
            let l = PyList::empty(py);
            for v in a {
                l.append(to_py(py, v)?)?;
            }
            l.into_any()
        }
        Value::Object(m) => {
            let d = PyDict::new(py);
            for (k, v) in m {
                d.set_item(k, to_py(py, v)?)?;
            }
            d.into_any()
        }
    })
}

#[pyclass(module = "takler_core_native.summary")]
struct Kernel {
    pending: Vec<SummaryNode>,
    nodes: Py<PyDict>,
    order: Py<PyList>,
    assembly: Assembly,
    node_class: Py<PyAny>,
    prepared_native: bool,
    native_pages: usize,
    fallback_pages: usize,
}
#[pymethods]
impl Kernel {
    #[new]
    #[pyo3(signature=(scope, depth, old_size, limit, node_class))]
    fn new(
        py: Python<'_>,
        scope: String,
        depth: Option<usize>,
        old_size: usize,
        limit: usize,
        node_class: Py<PyAny>,
    ) -> Self {
        Self {
            pending: Vec::new(),
            nodes: PyDict::new(py).unbind(),
            order: PyList::empty(py).unbind(),
            assembly: Assembly::new(scope, depth, old_size, limit),
            node_class,
            prepared_native: false,
            native_pages: 0,
            fallback_pages: 0,
        }
    }

    // Return ONLY header data for the original Python header validator. The
    // actual nodes are checked here, retained privately, and consumed by append.
    fn prepare<'py>(&mut self, py: Python<'py>, raw: &[u8]) -> PyResult<Bound<'py, PyAny>> {
        self.pending.clear();
        self.prepared_native = false;
        let page = decode_page(raw).map_err(|_| fallback())?;
        let mut header = page.header;
        let pending = page.nodes;
        // A root witness preserves the nonempty-page check in PageReply. Its
        // node checks are NOT evidence for actual nodes: those were all checked
        // above (including each node's generation membership and duplicates).
        header.insert("nodes".into(), Value::Array(if pending.is_empty() { vec![] } else {
            vec![serde_json::json!({"path":"/", "node_kind":"bunch", "type_id":"header-witness", "status":"unknown", "suspended":false})]
        }));
        self.pending = pending;
        self.prepared_native = true;
        self.native_pages += 1;
        to_py(py, &Value::Object(header))
    }

    fn stage_validated(&mut self, nodes: &Bound<'_, PyAny>) -> PyResult<()> {
        self.pending.clear();
        for n in nodes.try_iter()? {
            self.pending.push(from_model(&n?)?);
        }
        // A header rejected by Python can still pass strict decoding of the
        // original bytes (for example, the integer token -0). Count it once.
        if self.prepared_native {
            self.native_pages -= 1;
            self.prepared_native = false;
        }
        self.fallback_pages += 1;
        Ok(())
    }

    fn append(&mut self, py: Python<'_>) -> PyResult<()> {
        self.prepared_native = false;
        let nodes = self.nodes.bind(py);
        let order = self.order.bind(py);
        for n in self.pending.drain(..) {
            let path = PyString::new(py, &n.path);
            let has_parent = match self.assembly.required_parent(&n.path) {
                None => true,
                Some(parent) => nodes.contains(parent)?,
            };
            self.assembly
                .append(&n, nodes.contains(&path)?, has_parent)
                .map_err(assembly_error)?;
            // Use the ORIGINAL public dataclass constructor. No substitute native
            // view or unchecked Python allocation; this cost belongs in timing.
            let row = self.node_class.bind(py).call1((
                &path,
                n.node_kind,
                n.type_id,
                n.status,
                n.suspended,
                n.attempt_id,
                n.submission_unknown,
            ))?;
            nodes.set_item(&path, row)?;
            order.append(&path)?;
        }
        Ok(())
    }

    fn finish<'py>(
        &self,
        py: Python<'py>,
    ) -> PyResult<(Bound<'py, PyDict>, Bound<'py, PyTuple>, usize)> {
        let order = self.order.bind(py);
        let first = if order.is_empty() {
            None
        } else {
            Some(order.get_item(0)?.extract::<String>()?)
        };
        let size = self
            .assembly
            .finish(first.as_deref())
            .map_err(assembly_error)?;
        Ok((self.nodes.bind(py).clone(), order.to_tuple(), size))
    }

    fn counts(&self) -> (usize, usize) {
        (self.native_pages, self.fallback_pages)
    }
}

pub(crate) fn register(parent: &Bound<'_, PyModule>) -> PyResult<()> {
    let m = PyModule::new(parent.py(), "takler_core_native.summary")?;
    m.add_class::<Kernel>()?;
    m.add("Fallback", m.py().get_type::<Fallback>())?;
    m.add("AssemblyError", m.py().get_type::<AssemblyError>())?;
    m.add("BudgetError", m.py().get_type::<BudgetError>())?;
    parent.add("SUMMARY_API", 1)?;
    parent.add("summary", m)
}
