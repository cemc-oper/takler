//! Explicit v3 fragments from the private runtime pin. No file access or
//! serialization of a whole engine. Only an in-flight attempt gets a secret.
use crate::fixed::{Fixed, summary};
use pyo3::{exceptions::PyValueError, prelude::*, types::PyBytes};
use serde_json::{Map, Value, json};
use takler_core::{FrozenNode, Kind, Status};

type Bytes<'py> = Bound<'py, PyBytes>;
pub(super) type Fragments<'py> = (
    Bytes<'py>,
    Bytes<'py>,
    Option<Bytes<'py>>,
    Option<(Bytes<'py>, Bytes<'py>, bool)>,
);

fn pack<'py>(py: Python<'py>, v: &Value) -> PyResult<Bytes<'py>> {
    let encoded =
        serde_json::to_vec(v).map_err(|_| PyValueError::new_err("invalid private record"))?;
    Ok(PyBytes::new(py, &encoded))
}

fn type_id(kind: Kind) -> &'static str {
    match kind {
        Kind::Task => "takler.task",
        Kind::Shell => "takler.shell",
        Kind::Container => "takler.container",
        Kind::Flow => "takler.flow",
        Kind::Bunch => "takler.bunch",
    }
}

fn definition(row: &FrozenNode, script: Option<&str>) -> Value {
    let s = &row.spec;
    let mut data = json!({
        "type_id":type_id(s.type_id), "name":s.name, "user_parameters":s.user_parameters,
        "default_node_status":s.default_node_status, "children":[],
        "trigger":s.trigger, "complete_trigger":s.complete_trigger,
        "events":s.events, "meters":s.meters,
        "limits":s.limits, "in_limits":s.in_limits, "times":s.times,
    });
    if let Some(repeat) = &s.repeat {
        data["repeat"] = json!(repeat);
    }
    if s.type_id == Kind::Shell {
        data["script_path"] = json!(script);
    }
    data
}

fn state(row: &FrozenNode) -> Value {
    json!({"status":row.runtime.status as u8 + 1, "suspended":row.runtime.suspended})
}

impl Fixed {
    fn runtime_record(&self, row: &FrozenNode, calendar: Option<&[u8]>) -> PyResult<Value> {
        let s = &row.spec;
        let r = &row.runtime;
        let kind = match s.type_id {
            Kind::Flow => "flow",
            Kind::Container => "container",
            Kind::Task | Kind::Shell => "task",
            Kind::Bunch => return Err(PyValueError::new_err("invalid arena kind")),
        };
        let mut usage = Map::new();
        for pool in &s.limits {
            let (_, value, holders) = self
                .root
                .pool(Some(&row.path), &pool.name)
                .map_err(crate::exception)?;
            usage.insert(
                pool.name.clone(),
                json!({"value":value,"node_paths":holders}),
            );
        }
        let mut data = json!({
            "kind":kind, "state":state(row),
            "trigger_free":s.trigger.is_some() && r.free_trigger,
            "complete_trigger_free":s.complete_trigger.is_some() && r.free_complete_trigger,
            "is_complete_triggered":r.complete_triggered,
            "event_values":s.events.iter().zip(&r.events).map(|(k,v)|(k.name.clone(),json!(v))).collect::<Map<_,_>>(),
            "meter_values":s.meters.iter().zip(&r.meters).map(|(k,v)|(k.name.clone(),json!(v))).collect::<Map<_,_>>(),
            "limit_usage":usage, "repeat_value":r.repeat_value(),
            "time_free":s.times.iter().zip(&r.time_free).map(|(k,v)|(k.time.clone(),json!(v))).collect::<Map<_,_>>(),
            "runtime_data":{},
        });
        if let Some(flow) = &r.flow_state {
            data["begun"] = json!(flow.begun);
            // The host converts its pinned local wall times to aware timestamps.
            data["calendar"] = serde_json::from_slice(calendar.unwrap_or_default())
                .map_err(|_| PyValueError::new_err("invalid calendar"))?;
            data["definition_generation"] = json!(flow.definition_generation);
        } else if s.type_id.is_task() {
            let e = &r.execution;
            let d = e.details.as_deref();
            data["definition_generation"] = json!(r.task_generation);
            data["task_id"] = json!(e.task_id);
            data["try_no"] = json!(e.try_no);
            data["aborted_reason"] = json!(e.reason);
            data["submission_unknown_reason"] = json!(e.unknown);
            data["attempt_id"] = json!(d.and_then(|v| v.attempt_id.as_ref()));
            data["submitted_at"] = json!(d.and_then(|v| v.submitted_at.as_ref()));
            data["started_at"] = json!(d.and_then(|v| v.started_at.as_ref()));
            data["ended_at"] = json!(d.and_then(|v| v.ended_at.as_ref()));
            data["job_path"] = json!(d.and_then(|v| v.job_path.as_ref()));
            data["jobout_path"] = json!(d.and_then(|v| v.jobout_path.as_ref()));
            data["orvix_info_path"] = json!(d.and_then(|v| v.orvix_info_path.as_ref()));
        }
        Ok(data)
    }

    pub(super) fn fragments<'py>(
        &self,
        py: Python<'py>,
        index: usize,
        path: &str,
        calendar: Option<&[u8]>,
        script: Option<&str>,
        plain: bool,
    ) -> PyResult<Fragments<'py>> {
        let row = self
            .root
            .node_at(index)
            .filter(|item| item.path.as_ref() == path)
            .ok_or_else(|| PyValueError::new_err("stale checkpoint path"))?;
        let runtime = self.runtime_record(row, calendar)?;
        let secret = if row.spec.type_id.is_task()
            && matches!(row.runtime.status, Status::Submitted | Status::Active)
        {
            let d = row.runtime.execution.details.as_deref();
            let attempt = d
                .and_then(|v| v.attempt_id.as_deref())
                .filter(|a| !a.is_empty());
            let password = d
                .and_then(|v| v.password.as_ref())
                .map(|p| p.expose())
                .filter(|p| !p.is_empty());
            if let (Some(a), Some(p)) = (attempt, password) {
                Some(pack(py, &json!({"attempt_id":a,"password":p}))?)
            } else {
                None
            }
        } else {
            None
        };
        let public = if plain { plain_read(py, row)? } else { None };
        Ok((
            pack(py, &definition(row, script))?,
            pack(py, &runtime)?,
            secret,
            public,
        ))
    }
}

// Fast projection for ordinary waiting rows only. Keep user parameters,
// attempt details, redaction and extension fields in the host allowlist.
fn plain_read<'py>(
    py: Python<'py>,
    row: &FrozenNode,
) -> PyResult<Option<(Bytes<'py>, Bytes<'py>, bool)>> {
    let s = &row.spec;
    let r = &row.runtime;
    let e = &r.execution;
    if !matches!(s.type_id, Kind::Task | Kind::Container)
        || s.repeat.is_some()
        || !s.user_parameters.is_empty()
        || !s.limits.is_empty()
        || !s.events.is_empty()
        || !s.meters.is_empty()
        || !s.times.is_empty()
        || e.details.is_some()
        || e.unknown.is_some()
        || e.reason.is_some()
        || e.task_id.is_some()
        || e.try_no != 0
    {
        return Ok(None);
    }
    let node = summary(row, type_id(s.type_id).into());
    let Ok(bytes) = takler_query::encode_summary(&node) else {
        return Ok(None);
    };
    // Fixed-root verification compares the encoded fragment after a Python
    // restore. Preserve project_show's insertion order, including nested needs.
    let mut public = json!({
        "name":s.name, "type_id":node.type_id, "node_kind":node.node_kind,
        "state":state(row), "user_parameters":[],
    });
    let generated = if s.type_id == Kind::Task {
        public["task_id"] = Value::Null;
        public["try_no"] = json!(0);
        public["attempt_id"] = Value::Null;
        public["definition_generation"] = json!(r.task_generation);
        for key in [
            "submitted_at",
            "started_at",
            "ended_at",
            "aborted_reason",
            "submission_unknown_reason",
            "job_path",
            "jobout_path",
            "orvix_info_path",
        ] {
            public[key] = Value::Null;
        }
        json!([
            {"name":"TASK","value":s.name},
            {"name":"TAKLER_NAME","value":node.path},
            {"name":"TAKLER_RID","value":null},
            {"name":"TAKLER_ATTEMPT_ID","value":null},
            {"name":"TAKLER_TRY_NO","value":0},
        ])
    } else {
        json!([])
    };
    public["generated_parameters"] = generated;
    public["redacted_parameters"] = json!([]);
    if let Some(expr) = &s.trigger {
        public["trigger"] = json!(expr);
    }
    if let Some(expr) = &s.complete_trigger {
        public["complete_trigger"] = json!(expr);
    }
    for field in ["events", "meters", "limits"] {
        public[field] = json!([]);
    }
    let needs = s.in_limits.iter().map(|need| {
        json!({"limit_name":need.limit_name, "tokens":need.tokens, "node_path":need.node_path})
    }).collect::<Vec<_>>();
    public["in_limit_manager"] = json!({"in_limit_list": needs});
    public["times"] = json!([]);
    // Only this subset can be reconstructed solely from the public summary,
    // generation, and child paths. All other records keep the general codec.
    let simple = s.trigger.is_none() && s.complete_trigger.is_none() && s.in_limits.is_empty();
    Ok(Some((pack(py, &public)?, PyBytes::new(py, &bytes), simple)))
}
