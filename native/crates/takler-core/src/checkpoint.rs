//! Private, data-only savepoints for the embedded owner. No process-local
//! keys, cached expressions or dense holder indices survive a rebuild.
//! Encoding and I/O belong to the owning service, never the scheduler.
use crate::{
    AttemptDetails, Bunch, Engine, Error, Execution, Extension, FlowState, HaltCause, JobPassword,
    Kind, Parameter, Runtime, RuntimeVersion, Spec, Status, Value,
    calendar::{RepeatSpec, TimeSpec},
    model::{Event, LimitSpec, Meter, Need},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashSet},
    sync::Arc,
};

const INVALID: Error = Error::State("invalid embedded tree checkpoint");

/// A cheap reference to an already committed tree. The background encoder
/// can traverse it after the engine has moved on to a new revision.
pub struct PinnedTree {
    version: Arc<RuntimeVersion>,
    last_generation: u64,
    last_attempt: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TreeImage {
    revision: u64,
    last_generation: u64,
    last_attempt: u64,
    halted: bool,
    nodes: Vec<SavedNode>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SavedNode {
    depth: usize,
    generation: u64,
    #[serde(with = "Shape")]
    spec: Spec,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    implementation: Option<(String, Vec<u8>)>,
    state: State,
}

// Keep the public DefinitionDocument parser strict. The private, flat
// representation also covers compiled extension data and edited parameters.
#[derive(Serialize, Deserialize)]
#[serde(remote = "Spec", deny_unknown_fields)]
struct Shape {
    name: String,
    type_id: Kind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    script_path: Option<String>,
    #[serde(skip)]
    extension: Option<Box<Extension>>,
    #[serde(skip)]
    flows: Vec<Spec>,
    #[serde(skip)]
    children: Vec<Spec>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    user_parameters: Vec<Parameter>,
    default_node_status: Status,
    initially_suspended: bool,
    max_tries: u16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    trigger: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    complete_trigger: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    repeat: Option<RepeatSpec>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    times: Vec<TimeSpec>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    events: Vec<Event>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    meters: Vec<Meter>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    limits: Vec<LimitSpec>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    in_limits: Vec<Need>,
}

// JobPassword and AttemptDetails have no blanket serializer. Only this
// private type can carry an embedded execution's credential across a cut.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct State {
    status: Status,
    suspended: bool,
    complete_triggered: bool,
    free_trigger: bool,
    free_complete_trigger: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    time_free: Vec<bool>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    events: Vec<bool>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    meters: Vec<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    repeat: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    flow: Option<Box<FlowState>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    generation: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    execution: Option<Execution>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    credential: Option<(String, String)>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    generated: BTreeMap<String, Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    used: Vec<u32>,
}

impl Engine {
    /// Only the embedded owner uses an unnamed, empty Bunch and a manual
    /// service halt. Reject builder-only fields instead of dropping them.
    pub fn pin_checkpoint(&mut self) -> Result<PinnedTree, Error> {
        if !self.bunch.name.is_empty()
            || !self.bunch.parameters.is_empty()
            || !self.bunch.limits.is_empty()
            || self.bunch.extension.is_some()
            || self.round.is_some()
            || self.pending.is_some()
            || self.incomplete_claims
            || self.service.stopping()
            || self.service.recovering()
            || (!self.service.running() && self.service.causes() != [HaltCause::Manual])
            || self
                .effects
                .as_ref()
                .is_some_and(|effects| !effects.is_empty())
        {
            return Err(INVALID);
        }
        Ok(PinnedTree {
            version: self.pin_runtime()?,
            last_generation: self.last_generation,
            last_attempt: self.last_attempt,
        })
    }
}

impl PinnedTree {
    pub fn image(&self) -> Result<TreeImage, Error> {
        let mut nodes = Vec::new();
        for node in self.version.nodes() {
            let mut spec = node.spec.as_ref().clone();
            let implementation = spec.extension.take().map(|v| (v.type_id, v.data));
            let runtime = &node.runtime;
            let mut execution = runtime.execution.clone();
            let credential = match execution.details.take() {
                None => None,
                Some(mut details) => {
                    let id = details.attempt_id.take().ok_or(INVALID)?;
                    let password = details.password.take().ok_or(INVALID)?;
                    if *details != AttemptDetails::default() {
                        return Err(INVALID);
                    }
                    Some((id, password.expose().to_owned()))
                }
            };
            nodes.push(SavedNode {
                depth: node.path.matches('/').count(),
                generation: node.key.generation,
                spec,
                implementation,
                state: State {
                    status: runtime.status,
                    suspended: runtime.suspended,
                    complete_triggered: runtime.complete_triggered,
                    free_trigger: runtime.free_trigger,
                    free_complete_trigger: runtime.free_complete_trigger,
                    time_free: runtime.time_free.clone(),
                    events: runtime.events.clone(),
                    meters: runtime.meters.clone(),
                    repeat: runtime.repeat_value(),
                    flow: runtime.flow_state.clone(),
                    generation: runtime.task_generation.clone(),
                    execution: (execution != Execution::default()).then_some(execution),
                    credential,
                    generated: runtime
                        .generated
                        .iter()
                        .map(|(k, v)| ((*k).into(), v.clone()))
                        .collect(),
                    used: runtime.limits.values().map(|l| l.used).collect(),
                },
            });
        }
        Ok(TreeImage {
            revision: self.version.revision,
            last_generation: self.last_generation,
            last_attempt: self.last_attempt,
            halted: self.version.service.halted(),
            nodes,
        })
    }
}

impl TreeImage {
    /// Rebind every definition on a fresh process-local engine. Neither
    /// the old owner nor a reader of its version is modified on error.
    pub fn restore(self) -> Result<Engine, Error> {
        if self.revision == 0
            || self.revision == u64::MAX
            || self.last_generation == u64::MAX
            || self.last_attempt == u64::MAX
        {
            return Err(INVALID);
        }
        let mut parents = Vec::new();
        let mut rows = Vec::with_capacity(self.nodes.len());
        let mut states = Vec::with_capacity(self.nodes.len());
        let mut generations = HashSet::new();
        let mut current = 0;
        for SavedNode {
            depth,
            generation,
            mut spec,
            implementation,
            state,
        } in self.nodes
        {
            if depth == 0
                || depth > parents.len() + 1
                || generation == 0
                || generation > self.last_generation
                || spec.max_tries == 0
                || (!spec.type_id.is_task() && spec.max_tries != 1)
            {
                return Err(INVALID);
            }
            parents.truncate(depth - 1);
            if parents.is_empty() {
                if !generations.insert(generation) {
                    return Err(INVALID);
                }
                current = generation;
            }
            if generation != current {
                return Err(INVALID);
            }
            if let Some((kind, data)) = implementation {
                if spec.type_id != Kind::Task {
                    return Err(INVALID);
                }
                spec.register(kind, data)?;
            }
            let parent = parents.last().copied();
            parents.push(rows.len());
            rows.push((parent, spec));
            states.push((generation, state));
        }
        let mut e = Engine::from_flows(vec![], Bunch::default())?;
        e.install_preorder(rows, false)?;
        e.last_generation = self.last_generation;
        e.last_attempt = self.last_attempt;
        let mut attempts = HashSet::new();
        let mut totals = Vec::new();
        for (id, (generation, state)) in states.into_iter().enumerate() {
            let node = &mut e.nodes[id];
            node.generation = generation;
            node.child_counts = [0; 6];
            if state.used.len() != node.runtime.limits.len()
                || state
                    .meters
                    .iter()
                    .zip(&node.spec.meters)
                    .any(|(v, m)| !(m.min_value..=m.max_value).contains(v))
            {
                return Err(INVALID);
            }
            if let Some(a) = state.execution.as_ref().and_then(|v| v.attempt)
                && (a == 0
                    || a > self.last_attempt
                    || !attempts.insert(a)
                    || !node.kind().is_task())
            {
                return Err(INVALID);
            }
            if !state.used.is_empty() {
                totals.push((id, state.used.clone()));
            }
            state.restore(&mut node.runtime)?;
            if let Some(parent) = e.nodes[id].parent {
                let status = e.nodes[id].status();
                e.nodes[parent].child_counts[status as usize] += 1;
            }
        }
        for id in 0..e.nodes.len() {
            let node = &e.nodes[id];
            if node.kind().is_task() && node.status().holds_resources() {
                e.reconcile_limits(e.key_at(id))?;
            }
        }
        e.audit_resources()?;
        for (id, expected) in totals {
            if e.nodes[id]
                .runtime
                .limits
                .values()
                .map(|pool| pool.used)
                .ne(expected)
            {
                return Err(INVALID);
            }
        }
        e.halt(self.halted);
        e.journal = crate::changes::Journal::restored(self.revision);
        e.manage_subtrees();
        Ok(e)
    }
}

impl State {
    fn restore(self, r: &mut Runtime) -> Result<(), Error> {
        if r.events.len() != self.events.len()
            || r.meters.len() != self.meters.len()
            || r.time_free.len() != self.time_free.len()
            || r.flow_state.is_some() != self.flow.is_some()
            || self
                .flow
                .as_ref()
                .and_then(|f| f.observed_minute)
                .is_some_and(|m| m >= 1440)
        {
            return Err(INVALID);
        }
        match (r.repeat.as_mut(), self.repeat) {
            (Some(v), Some(number)) => v.change(number)?,
            (None, None) => {}
            _ => return Err(INVALID),
        }
        r.status = self.status;
        r.suspended = self.suspended;
        r.complete_triggered = self.complete_triggered;
        r.free_trigger = self.free_trigger;
        r.free_complete_trigger = self.free_complete_trigger;
        r.time_free = self.time_free;
        r.events = self.events;
        r.meters = self.meters;
        r.flow_state = self.flow;
        r.task_generation = self.generation;
        r.execution = self.execution.unwrap_or_default();
        if let Some((id, password)) = self.credential {
            if id.is_empty()
                || password.is_empty()
                || r.execution.attempt.is_none()
                || r.execution.try_no == 0
            {
                return Err(INVALID);
            }
            r.execution.details = Some(Box::new(AttemptDetails {
                attempt_id: Some(id),
                password: Some(JobPassword::new(password)),
                ..Default::default()
            }));
        }
        for (key, mut value) in self.generated {
            let name = crate::local::generated_key(&key).ok_or(INVALID)?;
            if name == "TAKLER_TRY_NO"
                && let Value::Integer(n) = value
            {
                value = Value::Unsigned(n.try_into().map_err(|_| INVALID)?);
            }
            r.generated.insert(name, value);
        }
        Ok(())
    }
}
