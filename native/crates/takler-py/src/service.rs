//! Command decisions over immutable observations of the service's live nodes.
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use takler_core::{Decision, Status, decide};

type Candidate = (
    bool,
    u8,
    bool,
    Option<bool>,
    Option<bool>,
    Option<bool>,
    Option<bool>,
);
pub fn status(value: u8) -> PyResult<Status> {
    match value {
        1 => Ok(Status::Unknown),
        2 => Ok(Status::Complete),
        3 => Ok(Status::Queued),
        4 => Ok(Status::Submitted),
        5 => Ok(Status::Active),
        6 => Ok(Status::Aborted),
        _ => Err(PyValueError::new_err("invalid node status")),
    }
}

#[pyfunction]
fn select(candidates: Vec<Candidate>) -> PyResult<(usize, &'static str)> {
    let count = candidates.len();
    if count == 0 {
        return Err(PyValueError::new_err("empty scheduling slice"));
    }
    for (index, (task, state, paused, time, complete, trigger, capacity)) in
        candidates.into_iter().enumerate()
    {
        let action = match decide(
            task,
            status(state)?,
            paused,
            time,
            || complete,
            || trigger,
            || capacity,
        ) {
            Decision::Skip => continue,
            Decision::Submit => "submit",
            Decision::Complete => "complete",
            Decision::Descend => "descend",
            Decision::Capacity => "capacity",
            Decision::Trigger => "trigger",
            Decision::Completion => "completion",
            Decision::Time => "time",
        };
        return Ok((index + 1, action));
    }
    Ok((count, "skip"))
}

#[pyfunction]
fn accepts_report(
    state: u8,
    attached: bool,
    expected: Option<&str>,
    presented: &str,
) -> PyResult<bool> {
    Ok(takler_core::accepts_report(
        status(state)?,
        attached,
        expected,
        presented,
    ))
}

#[pyfunction]
fn launch_allowed(
    state: u8,
    current: bool,
    begun: bool,
    running: bool,
    unknown: bool,
) -> PyResult<bool> {
    Ok(takler_core::launch_allowed(
        status(state)?,
        current,
        begun,
        running,
        unknown,
    ))
}

type DeltaPaths = Option<(
    std::collections::BTreeSet<String>,
    std::collections::BTreeSet<String>,
)>;
#[pyfunction]
#[pyo3(signature=(scope,depth,changes))]
fn delta_paths(
    scope: &str,
    depth: Option<usize>,
    changes: Vec<(String, bool, bool)>,
) -> DeltaPaths {
    let rows = changes
        .into_iter()
        .map(|(path, invalidate, summary)| takler_query::Change {
            path,
            invalidate,
            summary,
        });
    takler_query::delta(scope, depth, rows).map(|s| (s.updates, s.invalidated))
}

type TaskRow = (String, u8, Option<String>, Option<String>, bool);

#[pyfunction]
fn validate_recovery(
    tasks: Vec<TaskRow>,
    flows: std::collections::HashMap<String, Option<String>>,
    needs: takler_core::recovery::Requirements,
    usage: takler_core::recovery::Occupancy,
    credentials: std::collections::HashMap<String, String>,
) -> PyResult<Option<&'static str>> {
    let tasks = tasks
        .into_iter()
        .map(|(path, s, generation, attempt, tried)| {
            Ok(takler_core::recovery::RecoveryTask {
                path,
                state: status(s)?,
                generation,
                attempt,
                tried,
            })
        })
        .collect::<PyResult<_>>()?;
    Ok(takler_core::recovery::validate_recovery(tasks, flows, needs, usage, credentials).err())
}

pub fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(validate_recovery, m)?)?;
    m.add_function(wrap_pyfunction!(delta_paths, m)?)?;
    m.add_function(wrap_pyfunction!(accepts_report, m)?)?;
    m.add_function(wrap_pyfunction!(launch_allowed, m)?)?;
    m.add("SERVICE_API", 10)?;
    m.add_function(wrap_pyfunction!(select, m)?)?;
    Ok(())
}
