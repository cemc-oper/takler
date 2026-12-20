//! Local operations on the original builder's fields. Only the trusted host
//! can use these operations. No wire request maps to arbitrary field access.
use crate::Value;
use crate::{Engine, Error, Fields, JobPassword, Kind, NodeKey, Status};

fn invalid() -> Error {
    Error::State("invalid local field")
}

fn number(value: Value) -> Result<u64, Error> {
    match value {
        Value::Integer(v) => v.try_into().map_err(|_| invalid()),
        Value::Unsigned(v) => Ok(v),
        _ => Err(invalid()),
    }
}
fn boolean(value: Value) -> Result<bool, Error> {
    match value {
        Value::Bool(v) => Ok(v),
        _ => Err(invalid()),
    }
}
fn text(value: Value) -> Result<Option<String>, Error> {
    match value {
        Value::Text(v) => Ok(Some(v)),
        Value::Null => Ok(None),
        _ => Err(invalid()),
    }
}
fn elapsed(value: Value) -> Result<Option<f64>, Error> {
    match value {
        Value::Float(v) if v.is_finite() => Ok(Some(v)),
        Value::Null => Ok(None),
        _ => Err(invalid()),
    }
}
fn status(value: Value) -> Result<Status, Error> {
    let v = number(value)?.checked_sub(1).ok_or_else(invalid)?;
    Status::ALL.get(v as usize).copied().ok_or_else(invalid)
}
fn integer(value: Value) -> Result<i64, Error> {
    match value {
        Value::Integer(v) => Ok(v),
        _ => Err(invalid()),
    }
}
impl Engine {
    /// Transfer retained objects into an unpublished new layout. Old numeric
    /// indices, child counts, reservations and handles never cross layouts.
    pub fn inherit_local(&mut self, key: NodeKey, old: &Self, other: NodeKey) -> Result<(), Error> {
        self.require_control()?;
        let id = self.slot(key)?;
        let src = old.lookup(other)?;
        let dst = &mut self.nodes[id];
        if dst.kind() != src.kind() {
            return Err(invalid());
        }
        let r = &src.runtime;
        dst.runtime.suspended = r.suspended;
        dst.runtime.complete_triggered = r.complete_triggered;
        dst.runtime.execution.clone_from(&r.execution);
        dst.runtime.task_generation.clone_from(&r.task_generation);
        dst.runtime.flow_state.clone_from(&r.flow_state);
        dst.runtime.generated.clone_from(&r.generated);
        self.last_attempt = self.last_attempt.max(old.last_attempt);
        self.set_status(key, src.status(), false)
    }

    /// A prebuilt Python tree may contain status-only edits. Import its
    /// explicit holder table separately, just as the original builder does.
    pub fn import_local_field(
        &mut self,
        key: NodeKey,
        name: &str,
        pos: usize,
        value: Value,
    ) -> Result<(), Error> {
        if name == "node_status" {
            return self.set_raw_status(key, status(value)?);
        }
        self.set_local_field(key, name, pos, value)
    }

    pub fn set_local_field(
        &mut self,
        key: NodeKey,
        name: &str,
        pos: usize,
        value: Value,
    ) -> Result<(), Error> {
        let id = self.slot(key)?;
        if name != "suspended" || !matches!(value, Value::Bool(true)) {
            self.require_control()?;
        }
        let n = &mut self.nodes[id];
        let r = &mut n.runtime;
        let e = &mut r.execution;
        let mut fields = Fields::RUNTIME;
        // A public refresh may be useful even when the value is unchanged.
        // Only actual dependency inputs should drive another scheduling pass.
        let mut schedule = false;
        fn assign<T: PartialEq>(dst: &mut T, next: T) -> bool {
            let changed = *dst != next;
            *dst = next;
            changed
        }
        match name {
            "node_status" => return self.set_status(key, status(value)?, false),
            "suspended" => {
                schedule = assign(&mut r.suspended, boolean(value)?);
                fields = Fields::SUMMARY;
            }
            "default_node_status" => {
                let status = status(value)?;
                if !matches!(status, Status::Queued | Status::Complete) {
                    return Err(invalid());
                }
                schedule = assign(&mut n.spec.default_node_status, status);
                fields = Fields::DEFINITION | Fields::RUNTIME;
            }
            "is_complete_triggered" => {
                schedule = assign(&mut r.complete_triggered, boolean(value)?)
            }
            "definition_generation" if n.spec.type_id != Kind::Flow => {
                schedule = assign(&mut r.task_generation, text(value)?)
            }
            "begun"
            | "definition_generation"
            | "initial_time"
            | "flow_time"
            | "initial_real_time"
            | "last_real_time"
            | "duration"
            | "increment" => {
                let f = r.flow_state.as_deref_mut().ok_or_else(invalid)?;
                match name {
                    "begun" => schedule = assign(&mut f.begun, boolean(value)?),
                    "definition_generation" => {
                        schedule = assign(&mut f.definition_generation, text(value)?)
                    }
                    "initial_time" => f.calendar.initial_time = text(value)?,
                    "flow_time" => schedule = assign(&mut f.calendar.flow_time, text(value)?),
                    "initial_real_time" => f.calendar.initial_real_time = text(value)?,
                    "last_real_time" => {
                        schedule = assign(&mut f.calendar.last_real_time, text(value)?)
                    }
                    "duration" => f.calendar.duration = elapsed(value)?,
                    _ => f.calendar.increment = elapsed(value)?,
                }
            }
            "try_no" => {
                e.try_no = number(value)?;
                fields = Fields::ATTEMPT;
            }
            "task_id" => {
                e.task_id = text(value)?;
                fields = Fields::ATTEMPT;
            }
            "submission_unknown_reason" => schedule = assign(&mut e.unknown, text(value)?),
            "aborted_reason" => e.reason = text(value)?,
            "job_password" | "attempt_id" | "submitted_at" | "started_at" | "ended_at"
            | "job_path" | "jobout_path" | "orvix_info_path" => {
                let text: Option<String> = text(value)?;
                let d = e.details.get_or_insert_with(Default::default);
                match name {
                    "job_password" => d.password = text.map(JobPassword::new),
                    "attempt_id" => {
                        if text.is_some() && e.attempt.is_none() {
                            self.last_attempt =
                                self.last_attempt.checked_add(1).ok_or_else(invalid)?;
                            e.attempt = Some(self.last_attempt);
                        }
                        if text.is_none() {
                            e.attempt = None;
                        }
                        d.attempt_id = text;
                    }
                    "submitted_at" => {
                        e.submitted = text.is_some();
                        d.submitted_at = text;
                    }
                    "started_at" => {
                        e.started = text.is_some();
                        d.started_at = text;
                    }
                    "ended_at" => {
                        e.ended = text.is_some();
                        d.ended_at = text;
                    }
                    "job_path" => d.job_path = text,
                    "jobout_path" => d.jobout_path = text,
                    _ => d.orvix_info_path = text,
                }
                fields = Fields::ATTEMPT;
            }
            "event" => {
                schedule = assign(r.events.get_mut(pos).ok_or_else(invalid)?, boolean(value)?)
            }
            "meter" => {
                let meter = n.spec.meters.get(pos).ok_or_else(invalid)?;
                let v = integer(value)?;
                if !(meter.min_value..=meter.max_value).contains(&v) {
                    return Err(invalid());
                }
                schedule = assign(&mut r.meters[pos], v);
            }
            "time" => {
                schedule = assign(
                    r.time_free.get_mut(pos).ok_or_else(invalid)?,
                    boolean(value)?,
                )
            }
            "trigger" if pos == 0 => schedule = assign(&mut r.free_trigger, boolean(value)?),
            "trigger" => schedule = assign(&mut r.free_complete_trigger, boolean(value)?),
            "repeat" => return self.set_repeat(key, integer(value)?),
            "TASK" | "TAKLER_NAME" | "TAKLER_RID" | "TAKLER_ATTEMPT_ID" | "TAKLER_TRY_NO"
            | "DATE" | "TIME" | "TAKLER_SCRIPT" | "TAKLER_JOB" | "TAKLER_JOBOUT" => {
                let key = [
                    "TASK",
                    "TAKLER_NAME",
                    "TAKLER_RID",
                    "TAKLER_ATTEMPT_ID",
                    "TAKLER_TRY_NO",
                    "DATE",
                    "TIME",
                    "TAKLER_SCRIPT",
                    "TAKLER_JOB",
                    "TAKLER_JOBOUT",
                ]
                .into_iter()
                .find(|k| *k == name)
                .ok_or_else(invalid)?;
                if r.generated.get(key) == Some(&value) {
                    return Ok(());
                }
                r.generated.insert(key, value);
                // Attempt and clock variables are derived from runtime.
                // Explicit user parameter edits below still invalidate scope.
            }
            "parameter" => {
                let param = n.spec.user_parameters.get_mut(pos).ok_or_else(invalid)?;
                schedule = assign(&mut param.value, value);
                fields = Fields::PARAMETERS | Fields::DEFINITION;
            }
            "limit" => {
                let limit = n.spec.limits.get(pos).ok_or_else(invalid)?.name.clone();
                let path = n.path.clone();
                return self.set_capacity(
                    &path,
                    &limit,
                    number(value)?.try_into().map_err(|_| invalid())?,
                );
            }
            "value"
                if n.spec.limits.get(pos).is_some_and(|l| {
                    number(value.clone()).ok() == r.current_tokens(&l.name).map(u64::from)
                }) =>
            {
                return Ok(());
            }
            _ => return Err(invalid()),
        }
        self.journal.scheduling.state |= schedule;
        self.mark(id, fields);
        Ok(())
    }
}
