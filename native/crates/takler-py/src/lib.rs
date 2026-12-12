//! Private host interface. No callbacks, process launches or checkpoint I/O.
mod service;
mod version;
use pyo3::exceptions::{PyLookupError, PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use serde::Deserialize;
use serde_json::{Value, json};
use takler_core::{
    Control, Dependency, Engine, Error, Outcome, Report, Slice, Spec, Status, Ticket, Update,
};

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

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum ResultKind {
    Submitted,
    Inline,
    Unknown,
    NotStarted,
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum Command {
    Begin {
        flow: Option<String>,
    },
    Scan,
    Start {
        flow: Option<String>,
    },
    Next {
        budget: usize,
    },
    Authorize {
        ticket: Ticket,
    },
    Cancel {
        ticket: Ticket,
    },
    Settle {
        ticket: Ticket,
        outcome: ResultKind,
        #[serde(default)]
        detail: String,
    },
    Failure {
        ticket: Ticket,
        uncertain: bool,
        reason: String,
    },
    CanStart {
        ticket: Ticket,
    },
    Halt {
        value: bool,
    },
    Capacity {
        path: String,
        name: String,
        value: u32,
    },
    Report {
        path: String,
        attempt: u64,
        report: Report,
    },
    Meter {
        source: String,
        attempt: u64,
        path: String,
        name: String,
        value: i64,
    },
    Event {
        source: String,
        attempt: u64,
        path: String,
        name: String,
        value: bool,
    },
    Clock {
        path: String,
        hour: u16,
        minute: u16,
    },
    Requeue {
        path: String,
    },
    Suspend {
        path: String,
    },
    Resume {
        path: String,
    },
    Force {
        path: String,
        status: Status,
        #[serde(default)]
        recursive: bool,
    },
    Free {
        path: String,
    },
    Replace {
        path: String,
        flow: Box<Spec>,
    },
    Load {
        flow: Box<Spec>,
    },
    Inspect {
        path: Option<String>,
    },
    Usage {
        path: String,
        name: String,
    },
}

fn execute(e: &mut Engine, command: Command) -> Result<Value, Error> {
    use Command::*;
    match command {
        Begin { flow: Some(path) } => e.begin_flow(&path)?,
        Begin { flow: None } => e.begin()?,
        Scan => return Ok(json!(e.scan()?)),
        Start { flow } => e.start_round(flow.as_deref())?,
        Next { budget } => {
            return Ok(match e.next_action(budget)? {
                Slice::Submit(t) => json!({"submit":t}),
                Slice::Yield => json!("yield"),
                Slice::Done => json!("done"),
            });
        }
        Authorize { ticket } => e.authorize(&ticket)?,
        Cancel { ticket } => e.cancel_preparation(&ticket)?,
        CanStart { ticket } => return Ok(json!(e.can_start(&ticket))),
        Failure {
            ticket,
            uncertain,
            reason,
        } => return Ok(json!(e.submission_failure(&ticket, uncertain, reason)?)),
        Settle {
            ticket,
            outcome,
            detail,
        } => e.settle(
            &ticket,
            match outcome {
                ResultKind::Submitted => Outcome::Submitted,
                ResultKind::NotStarted => Outcome::NotStarted(detail),
                ResultKind::Unknown => Outcome::Unknown(detail),
                ResultKind::Inline => Outcome::Inline(detail),
            },
        )?,
        Halt { value } => e.halt(value),
        Capacity { path, name, value } => e.set_capacity(&path, &name, value)?,
        Report {
            path,
            attempt,
            report,
        } => e.report(&path, attempt, report)?,
        Event {
            source,
            attempt,
            path,
            name,
            value,
        } => e.update(&source, attempt, &path, Update::Event(&name, value))?,
        Meter {
            source,
            attempt,
            path,
            name,
            value,
        } => e.update(&source, attempt, &path, Update::Meter(&name, value))?,
        Clock { path, hour, minute } => e.update_calendar(&path, hour, minute)?,
        Requeue { path } => e.control(&path, Control::Requeue)?,
        Suspend { path } => e.control(&path, Control::Suspend)?,
        Resume { path } => e.control(&path, Control::Resume)?,
        Force {
            path,
            status,
            recursive,
        } => e.control(&path, Control::Force { status, recursive })?,
        Free { path } => e.control(&path, Control::Free(Dependency::All))?,
        Load { flow } => e.load(*flow)?,
        Replace { path, flow } => e.replace(&path, *flow)?,
        Usage { path, name } => return Ok(json!(e.usage(&path, &name)?)),
        Inspect { path } => {
            let row = |n: &takler_core::Node| {
                json!({"path":n.path(),"status":n.status(),
                "suspended":n.suspended(),"generation":n.generation(),"execution":n.execution()})
            };
            return Ok(match path {
                Some(path) => row(e.node(&path)?),
                None => Value::Array(e.nodes().map(row).collect()),
            });
        }
    }
    Ok(Value::Null)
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
    m.add_class::<version::PublicVersion>()?;
    m.add("API_VERSION", 1)?;
    m.add_class::<Core>()?;
    m.add(
        "AttemptMismatchError",
        m.py().get_type::<AttemptMismatchError>(),
    )?;
    m.add("ZombieError", m.py().get_type::<ZombieError>())?;
    Ok(())
}
