//! Private host interface. The service owner never calls back into Python.
mod checkpoint;
mod embedded;
mod fields;
mod fixed;
mod live;
mod service;
mod summary;
mod version;
use pyo3::exceptions::{PyLookupError, PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use serde_json::{Value, json};
use takler_core::{Engine, Error, Reply, Slice};

pyo3::create_exception!(takler_core_native, AttemptMismatchError, PyRuntimeError);
pyo3::create_exception!(takler_core_native, ZombieError, PyRuntimeError);

fn invalid(e: serde_json::Error) -> PyErr {
    PyValueError::new_err(e.to_string())
}

fn exception(e: Error) -> PyErr {
    let message = e.to_string();
    match e {
        Error::Evaluation { error, .. } => match error {
            takler_core::EvaluationError::TypeError => {
                pyo3::exceptions::PyTypeError::new_err(message)
            }
            takler_core::EvaluationError::NotImplementedError => {
                pyo3::exceptions::PyNotImplementedError::new_err(message)
            }
            takler_core::EvaluationError::OverflowError => {
                pyo3::exceptions::PyOverflowError::new_err(message)
            }
        },
        Error::AttemptMismatch => AttemptMismatchError::new_err(message),
        Error::ConflictingTaskId => ZombieError::new_err(message),
        Error::State(_) => PyRuntimeError::new_err(message),
        Error::Definition { .. } => PyValueError::new_err(message),
        Error::NotFound(_) => PyLookupError::new_err(message),
    }
}

fn execute(e: &mut Engine, command: takler_core::Command) -> Result<Value, Error> {
    Ok(match e.apply(command).result? {
        Reply::Done => Value::Null,
        Reply::Submitted(paths) => json!(paths),
        Reply::Bool(value) => json!(value),
        Reply::Usage(count, holders) => json!([count, holders]),
        Reply::Batch(batch) => json!(batch),
        Reply::Step(step) => match step {
            Slice::Submit(t) => json!({"submit":t}),
            Slice::Yield => json!("yield"),
            Slice::Done => json!("done"),
        },
        Reply::Inspect(path) => {
            let row = |n: &takler_core::Node| {
                json!({"path":n.path(),"status":n.status(),
                "suspended":n.suspended(),"generation":n.generation(),"execution":n.execution()})
            };
            match path {
                Some(path) => row(e.node(&path)?),
                None => Value::Array(e.nodes().map(row).collect()),
            }
        }
    })
}

#[pyclass(module = "takler_core_native")]
struct Core {
    engine: Engine,
    calls: u64,
    input_bytes: u64,
    output_bytes: u64,
}

#[pymethods]
impl Core {
    #[new]
    fn new(raw: &[u8]) -> PyResult<Self> {
        let engine =
            Engine::new(serde_json::from_slice(raw).map_err(invalid)?).map_err(exception)?;
        Ok(Self {
            engine,
            calls: 1,
            input_bytes: raw.len() as u64,
            output_bytes: 0,
        })
    }
    fn apply<'py>(&mut self, py: Python<'py>, raw: &[u8]) -> PyResult<Bound<'py, PyBytes>> {
        self.calls += 1;
        self.input_bytes += raw.len() as u64;
        let result = execute(
            &mut self.engine,
            serde_json::from_slice(raw).map_err(invalid)?,
        )
        .map_err(exception)?;
        let data = serde_json::to_vec(&result).map_err(invalid)?;
        self.output_bytes += data.len() as u64;
        Ok(PyBytes::new(py, &data))
    }
    fn counts(&self) -> (u64, u64, u64) {
        (self.calls, self.input_bytes, self.output_bytes)
    }
}

#[pymodule]
fn takler_core_native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    service::register(m)?;
    summary::register(m)?;
    m.add_class::<version::PublicVersion>()?;
    m.add("EMBEDDED_API", takler_runtime::EMBEDDED_API)?;
    m.add_class::<embedded::EmbeddedServer>()?;
    m.add("API_VERSION", 1)?;
    m.add_class::<Core>()?;
    m.add_class::<live::LiveCore>()?;
    m.add(
        "AttemptMismatchError",
        m.py().get_type::<AttemptMismatchError>(),
    )?;
    m.add("ZombieError", m.py().get_type::<ZombieError>())?;
    Ok(())
}
