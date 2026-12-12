//! Convert private scalar values, independently of the public query codecs.
use crate::live::LiveState;
use pyo3::IntoPyObjectExt;
use pyo3::prelude::*;
use pyo3::types::PyBool;
use serde_json::{Value, json};
use takler_core::{Error, JobPassword, Kind, NodeKey};

fn invalid() -> Error {
    Error::State("invalid field reference")
}

pub(crate) fn scalar(value: &Bound<'_, PyAny>) -> PyResult<takler_core::Value> {
    use takler_core::Value::*;
    if value.is_none() {
        return Ok(Null);
    }
    if value.is_instance_of::<PyBool>() {
        return value.extract().map(Bool);
    }
    if let Ok(s) = value.extract::<String>() {
        return Ok(Text(s));
    }
    if let Ok(i) = value.extract::<i64>() {
        return Ok(Integer(i));
    }
    if let Ok(i) = value.extract::<u64>() {
        return Ok(Unsigned(i));
    }
    value.extract::<f64>().map(Float)
}

pub(crate) fn python(py: Python<'_>, v: Value) -> PyResult<Py<PyAny>> {
    match v {
        Value::Null => Ok(py.None()),
        Value::Bool(v) => v.into_py_any(py),
        Value::String(v) => v.into_py_any(py),
        Value::Number(v) if v.is_i64() => v.as_i64().into_py_any(py),
        Value::Number(v) if v.is_u64() => v.as_u64().into_py_any(py),
        Value::Number(v) => v.as_f64().into_py_any(py),
        Value::Array(values) => values
            .into_iter()
            .map(|v| python(py, v))
            .collect::<PyResult<Vec<_>>>()?
            .into_py_any(py),
        _ => Err(crate::exception(invalid())),
    }
}

impl LiveState {
    /// Scalar reads and sorted holder snapshots, never an exported mutable node.
    pub fn local_field(&self, key: NodeKey, name: &str, pos: usize) -> Result<Value, Error> {
        let n = self.engine.lookup(key)?;
        let r = n.runtime();
        let e = &r.execution;
        let d = e.details.as_deref();
        let flow = || r.flow_state.as_deref().ok_or_else(invalid);
        let limit = || {
            n.attributes()
                .limits
                .get(pos)
                .map(|l| l.name.as_str())
                .ok_or_else(invalid)
        };
        Ok(match name {
            "node_status" => json!(r.status as u8 + 1),
            "computed" => json!(n.computed_status() as u8 + 1),
            "suspended" => json!(r.suspended),
            "default_node_status" => json!(n.attributes().default_node_status as u8 + 1),
            "is_complete_triggered" => json!(r.complete_triggered),
            "begun" => json!(flow()?.begun),
            "definition_generation" if n.kind() == Kind::Flow => {
                json!(flow()?.definition_generation)
            }
            "definition_generation" => json!(r.task_generation),
            "initial_time" => json!(flow()?.calendar.initial_time),
            "flow_time" => json!(flow()?.calendar.flow_time),
            "initial_real_time" => json!(flow()?.calendar.initial_real_time),
            "last_real_time" => json!(flow()?.calendar.last_real_time),
            "increment" => json!(flow()?.calendar.increment),
            "duration" => json!(flow()?.calendar.duration),
            "try_no" => json!(e.try_no),
            "task_id" => json!(e.task_id),
            "submission_unknown_reason" => json!(e.unknown),
            "aborted_reason" => json!(e.reason),
            "job_password" => json!(d.and_then(|v| v.password.as_ref()).map(JobPassword::expose)),
            "attempt_id" => json!(d.and_then(|v| v.attempt_id.as_ref())),
            "submitted_at" => json!(d.and_then(|v| v.submitted_at.as_ref())),
            "started_at" => json!(d.and_then(|v| v.started_at.as_ref())),
            "ended_at" => json!(d.and_then(|v| v.ended_at.as_ref())),
            "job_path" => json!(d.and_then(|v| v.job_path.as_ref())),
            "jobout_path" => json!(d.and_then(|v| v.jobout_path.as_ref())),
            "orvix_info_path" => json!(d.and_then(|v| v.orvix_info_path.as_ref())),
            "event" => json!(r.events.get(pos).ok_or_else(invalid)?),
            "meter" => json!(r.meters.get(pos).ok_or_else(invalid)?),
            "time" => json!(r.time_free.get(pos).ok_or_else(invalid)?),
            "trigger" if pos == 0 => json!(r.free_trigger),
            "trigger" => json!(r.free_complete_trigger),
            "repeat" => json!(r.repeat_value().ok_or_else(invalid)?),
            "TASK" | "TAKLER_NAME" | "TAKLER_RID" | "TAKLER_ATTEMPT_ID" | "TAKLER_TRY_NO"
            | "DATE" | "TIME" | "TAKLER_SCRIPT" | "TAKLER_JOB" | "TAKLER_JOBOUT" => {
                json!(r.generated(name))
            }
            "parameter" => json!(
                n.attributes()
                    .user_parameters
                    .get(pos)
                    .ok_or_else(invalid)?
                    .value
            ),
            "limit" => json!(n.capacity(limit()?).ok_or_else(invalid)?),
            "value" => json!(r.current_tokens(limit()?).ok_or_else(invalid)?),
            "node_paths" => json!(self.engine.usage(n.path(), limit()?)?.1),
            _ => return Err(invalid()),
        })
    }
}
