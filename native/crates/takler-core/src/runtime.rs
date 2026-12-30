//! Runtime data is separate from definition fields and bound dependencies.
//! No service identifiers or private credentials are serialized by the trace API.
use crate::{Engine, Execution, Id, Status, calendar::Repeat, model::Limit};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HaltCause {
    Manual,
    Recovery,
    CheckpointFailure,
}

/// Ephemeral authority for one recovered registry. It is never serialized.
#[derive(Clone, Copy, PartialEq, Eq)]
struct RecoveryPermit(u128);

impl std::fmt::Debug for RecoveryPermit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RecoveryPermit")
    }
}

#[derive(Clone, Default, Debug, PartialEq, Eq)]
pub struct ServiceState {
    recovery: Option<RecoveryPermit>,
    causes: Vec<HaltCause>,
    stopping: bool,
    halted_without_cause: bool,
}

impl ServiceState {
    pub fn causes(&self) -> &[HaltCause] {
        &self.causes
    }
    pub fn stopping(&self) -> bool {
        self.stopping
    }
    pub fn recovering(&self) -> bool {
        self.recovery.is_some()
    }
    pub fn running(&self) -> bool {
        !self.recovering() && !self.stopping && !self.halted()
    }
    pub fn halted(&self) -> bool {
        self.halted_without_cause || !self.causes.is_empty()
    }
    pub fn reason(&self) -> Option<&'static str> {
        use HaltCause::*;
        [
            (CheckpointFailure, "checkpoint failure"),
            (Recovery, "recovery pending"),
            (Manual, "manual pause"),
        ]
        .into_iter()
        .find_map(|(cause, text)| self.causes.contains(&cause).then_some(text))
    }
}

impl Engine {
    pub fn service(&self) -> &ServiceState {
        &self.service
    }
    pub(crate) fn require_control(&self) -> Result<(), crate::Error> {
        if self.service.recovering() {
            return Err(crate::Error::State("recovery pending"));
        }
        Ok(())
    }

    /// Install before publication. Neither a public state assignment nor a
    /// legacy resume command can consume this guard.
    pub fn protect_recovery(&mut self, permit: u128) -> Result<(), crate::Error> {
        if self.service.recovering()
            || !self.service.causes.contains(&HaltCause::Recovery)
            || permit == 0
        {
            return Err(crate::Error::State("invalid recovery hold"));
        }
        self.service.recovery = Some(RecoveryPermit(permit));
        Ok(())
    }

    pub(super) fn require_recovery(&self, permit: u128) -> Result<(), crate::Error> {
        if self.service.recovery != Some(RecoveryPermit(permit)) || self.service.stopping {
            return Err(crate::Error::State("invalid recovery session"));
        }
        Ok(())
    }

    pub fn release_recovery(&mut self, permit: u128) -> Result<(), crate::Error> {
        if self.service.recovery != Some(RecoveryPermit(permit))
            || self.service.stopping
            || self.service.causes.contains(&HaltCause::CheckpointFailure)
        {
            return Err(crate::Error::State("recovery pending"));
        }
        self.service.recovery = None;
        self.resume_service();
        Ok(())
    }

    /// Assignment of a whole, validated public ServerState. A caller can
    /// also halt without a reason, independently of the shutdown gate.
    pub fn configure_service(
        &mut self,
        causes: Vec<HaltCause>,
        halted: bool,
        stopping: bool,
    ) -> Result<(), crate::Error> {
        if (!halted && !causes.is_empty())
            || causes
                .iter()
                .enumerate()
                .any(|(i, c)| causes[..i].contains(c))
        {
            return Err(crate::Error::State("invalid service state"));
        }
        if self.service.recovering()
            && (!causes.contains(&HaltCause::Recovery)
                || (self.service.causes.contains(&HaltCause::Manual)
                    && !causes.contains(&HaltCause::Manual))
                || (self.service.stopping && !stopping))
        {
            return Err(crate::Error::State("recovery pending"));
        }
        let state = ServiceState {
            recovery: self.service.recovery,
            halted_without_cause: halted && causes.is_empty(),
            causes,
            stopping,
        };
        if self.service != state {
            self.service = state;
            self.journal.mark("/", crate::Fields::SERVICE);
        }
        Ok(())
    }
    pub fn set_halt(&mut self, cause: HaltCause, enabled: bool) {
        if self.service.recovering() && !enabled && cause != HaltCause::CheckpointFailure {
            return;
        }
        let before = self.service.causes.len();
        if enabled {
            if !self.service.causes.contains(&cause) {
                self.service.causes.push(cause)
            }
        } else {
            self.service.causes.retain(|c| *c != cause)
        }
        if before != self.service.causes.len() {
            self.journal.mark("/", crate::Fields::SERVICE);
        }
    }
    pub fn resume_service(&mut self) {
        if self.service.recovering() {
            return;
        }
        if std::mem::take(&mut self.service.halted_without_cause) {
            self.journal.mark("/", crate::Fields::SERVICE);
        }
        let before = self.service.causes.len();
        self.service
            .causes
            .retain(|c| *c == HaltCause::CheckpointFailure);
        if before != self.service.causes.len() {
            self.journal.mark("/", crate::Fields::SERVICE);
        }
    }
    pub fn begin_shutdown(&mut self) {
        if !self.service.stopping {
            self.journal.mark("/", crate::Fields::SERVICE);
        }
        self.service.stopping = true
    }
    pub fn begun(&self, path: &str) -> Result<bool, crate::Error> {
        Ok(self.started(self.id(path)?))
    }
}

#[derive(Default, Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CalendarState {
    pub initial_time: Option<String>,
    pub flow_time: Option<String>,
    pub duration: Option<f64>,
    pub increment: Option<f64>,
    pub initial_real_time: Option<String>,
    pub last_real_time: Option<String>,
}

#[derive(Default, Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FlowState {
    pub begun: bool,
    pub definition_generation: Option<String>,
    pub calendar: CalendarState,
    pub(super) observed_minute: Option<u16>,
}

/// Private material never derives Serialize or a value-revealing Debug.
#[derive(Clone, PartialEq, Eq)]
pub struct JobPassword(String);

impl JobPassword {
    pub fn new(value: String) -> Self {
        Self(value)
    }
    pub fn expose(&self) -> &str {
        &self.0
    }
}
impl std::fmt::Debug for JobPassword {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("[private]")
    }
}

/// Host-provided metadata of a real attempt. A numeric replay ID alone
/// cannot authorize a service report.
#[derive(Clone, Default, Debug, PartialEq, Eq)]
pub struct AttemptDetails {
    pub attempt_id: Option<String>,
    pub password: Option<JobPassword>,
    pub submitted_at: Option<String>,
    pub started_at: Option<String>,
    pub ended_at: Option<String>,
    pub job_path: Option<String>,
    pub jobout_path: Option<String>,
    pub orvix_info_path: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Runtime {
    pub status: Status,
    pub suspended: bool,
    pub execution: Execution,
    pub task_generation: Option<String>,
    pub complete_triggered: bool,
    pub free_trigger: bool,
    pub free_complete_trigger: bool,
    pub time_free: Vec<bool>,
    /// Values computed by a registered host (e.g. script paths) are bound
    /// by name. Passwords stay in the separate private attempt record.
    pub(super) generated: BTreeMap<&'static str, crate::Value>,
    pub events: Vec<bool>,
    pub meters: Vec<i64>,
    pub flow_state: Option<Box<FlowState>>,
    pub(super) repeat: Option<Repeat>,
    pub(super) limits: BTreeMap<String, Limit>,
}

impl Runtime {
    pub(super) fn clear_attempt(&mut self, try_no: u64) {
        self.execution = Execution {
            try_no,
            ..Default::default()
        };
        self.generated.retain(|k, _| {
            !matches!(
                *k,
                "TAKLER_RID" | "TAKLER_ATTEMPT_ID" | "TAKLER_JOB" | "TAKLER_JOBOUT"
            )
        });
    }

    pub fn generated(&self, name: &str) -> Option<&crate::Value> {
        self.generated.get(name)
    }
    pub fn repeat_value(&self) -> Option<i64> {
        self.repeat.as_ref().map(Repeat::number)
    }
    pub fn current_tokens(&self, name: &str) -> Option<u32> {
        self.limits.get(name).map(|l| l.used)
    }
}

impl Engine {
    pub(super) fn flow_state(&self, id: Id) -> &FlowState {
        self.nodes[self.nodes[id].flow]
            .runtime
            .flow_state
            .as_deref()
            .expect("flow")
    }
    pub(super) fn flow_state_mut(&mut self, id: Id) -> &mut FlowState {
        let flow = self.nodes[id].flow;
        self.nodes[flow]
            .runtime
            .flow_state
            .as_deref_mut()
            .expect("flow")
    }
}
