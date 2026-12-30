//! Deterministic scheduling operations with explicit inputs and no external I/O.
#![forbid(unsafe_code)]

mod batch;
pub use batch::{Batch, Item as BatchItem};
mod command;
pub use command::{Command, CommandResult, Effect, Reply, ResultKind};
mod admission;
mod calendar;
mod changes;
pub use admission::{Decision, decide};
pub use changes::{Change, ChangeBatch, Fields, FrozenNode, RuntimeVersion, Scheduling};
mod dispatch;
pub use dispatch::{Cursor, FlowPosition, HostSettlement, Outcome, Progress, Slice, Ticket};
mod child;
mod control;
pub use child::{ChildCredential, ChildIdentity, ChildMessage};
pub mod checkpoint;
mod execution;
mod local;
pub mod recovery;
mod replace;
pub use control::{Control, Dependency};
mod expression;
use expression::Expression;
pub use expression::{Binding, Source, Update};
mod evaluate;
pub use evaluate::EvaluationError;
mod definition;
mod model;
pub use execution::{Execution, Report, accepts_report, launch_allowed};
mod runtime;
pub use runtime::{
    AttemptDetails, CalendarState, FlowState, HaltCause, JobPassword, Runtime, ServiceState,
};
mod resources;
mod schedule;
pub use resources::Claim;
pub use schedule::SubtreeEffect;
pub mod syntax;
mod version;
use model::Limit;
pub use model::{Bunch, Definition, Extension, Kind, Parameter, Spec, Status, Value};
mod identity;
mod tree;
pub use identity::NodeKey;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::OnceLock;
pub use version::{PublicRecord, ReadVersion};

/// Internal indices are local to one tree layout. Handles survive unrelated edits.
type Id = usize;

#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    Definition {
        path: String,
        reason: &'static str,
    },
    NotFound(String),
    State(&'static str),
    Evaluation {
        path: String,
        error: EvaluationError,
    },
    AttemptMismatch,
    ConflictingTaskId,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Definition { path, reason } => write!(f, "{reason} at {path}"),
            Self::NotFound(path) => write!(f, "node not found at {path}"),
            Self::State(message) => f.write_str(message),
            Self::Evaluation { path, error } => write!(f, "{error:?} evaluating trigger at {path}"),
            Self::AttemptMismatch => f.write_str("attempt_mismatch"),
            Self::ConflictingTaskId => f.write_str("conflicting task_id"),
        }
    }
}
impl std::error::Error for Error {}

fn invalid(path: &str, reason: &'static str) -> Error {
    Error::Definition {
        path: path.to_owned(),
        reason,
    }
}

// A trusted in-process builder can carry redacted local parameters. Public
// definitions and checkpoints still reject reserved names at the wire boundary.
fn validate_parameters(path: &str, params: &[Parameter], local: bool) -> Result<(), Error> {
    let mut names = std::collections::HashSet::new();
    for p in params {
        if p.name.is_empty()
            || !names.insert(&p.name)
            || matches!(p.value, Value::Float(v) if !v.is_finite())
            || (!local
                && matches!(
                    p.name.to_uppercase().as_str(),
                    "TAKLER_PASS"
                        | "TAKLER_SECRET"
                        | "TAKLER_ATTEMPT_ID"
                        | "TAKLER_HOST"
                        | "TAKLER_PORT"
                ))
        {
            return Err(invalid(path, "invalid_parameter"));
        }
    }
    Ok(())
}

#[derive(Debug)]
pub struct Node {
    serial: u64,
    path: String,
    spec: Spec,
    runtime: Runtime,
    parent: Option<Id>,
    flow: Id,
    end: Id,
    generation: u64,
    trigger: OnceLock<Expression>,
    complete: OnceLock<Expression>,
    minutes: Vec<u16>,
    // None means a named Bunch limit. It is never inherited implicitly.
    resources: Vec<(Option<Id>, String, u32)>,
    unresolved: bool,
    child_counts: [usize; 6],
}

impl Node {
    pub fn runtime(&self) -> &Runtime {
        &self.runtime
    }
    pub fn suspended(&self) -> bool {
        self.runtime.suspended
    }
    pub fn capacity(&self, name: &str) -> Option<u32> {
        self.runtime.limits.get(name).map(|limit| limit.capacity)
    }
    pub fn path(&self) -> &str {
        &self.path
    }
    pub fn status(&self) -> Status {
        self.runtime.status
    }
    pub fn generation(&self) -> u64 {
        self.generation
    }
    pub fn kind(&self) -> Kind {
        self.spec.type_id
    }
}

#[derive(Debug)]
pub struct Engine {
    instance: u64,
    last_serial: u64,
    last_generation: u64,
    slots: HashMap<u64, Id>,
    nodes: Vec<Node>,
    index: HashMap<String, Id>,
    timed: Vec<Id>,
    flow_minutes: HashMap<Id, BTreeSet<u16>>,
    service: ServiceState,
    journal: changes::Journal,
    bunch: Bunch,
    last_attempt: u64,
    round: Option<Cursor>,
    pending: Option<dispatch::Pending>,
    outer_actions: Vec<dispatch::Pending>,
    incomplete_claims: bool,
    observations: Option<Vec<schedule::Check>>,
    /// A service owns external executions and keeps results outside the tree.
    effects: Option<Vec<SubtreeEffect>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BuildStep {
    Layout,
    Index,
    Expressions,
    Resources,
}

impl Engine {
    pub fn new(definition: Definition) -> Result<Self, Error> {
        Self::build_observed(definition, |_| {})
    }

    /// Report construction boundaries without introducing a clock into the core.
    pub fn build_observed(
        definition: Definition,
        mut observe: impl FnMut(BuildStep),
    ) -> Result<Self, Error> {
        Self::construct(definition, false, &mut observe)
    }

    /// Only for a trusted, locally constructed Python tree. A missing in-limit
    /// may be defined later. It prevents admission until the next rebind.
    pub fn from_builder(definition: Definition) -> Result<Self, Error> {
        Self::construct(definition, true, &mut |_| {})
    }

    fn construct(
        definition: Definition,
        building: bool,
        observe: &mut impl FnMut(BuildStep),
    ) -> Result<Self, Error> {
        if definition.kind != "takler.definition" || definition.schema_version != 1 {
            return Err(invalid("/", "unsupported_version"));
        }
        let mut root = definition.root;
        let (flows, bunch) = match root.type_id {
            Kind::Bunch
                if root.children.is_empty()
                    && !root.has_attributes()
                    && root.script_path.is_none()
                    && root.default_node_status == Status::Queued =>
            {
                (
                    std::mem::take(&mut root.flows),
                    Bunch {
                        name: root.name,
                        parameters: root.user_parameters,
                        limits: BTreeMap::new(),
                        extension: root.extension.map(|e| *e),
                    },
                )
            }
            Kind::Flow => (vec![root], Bunch::default()),
            _ => return Err(invalid("/", "unsupported_root")),
        };
        Self::build(flows, bunch, building, observe)
    }
    fn from_flows(flows: Vec<Spec>, bunch: Bunch) -> Result<Self, Error> {
        Self::build(flows, bunch, false, &mut |_| {})
    }
    fn build(
        flows: Vec<Spec>,
        bunch: Bunch,
        building: bool,
        observe: &mut impl FnMut(BuildStep),
    ) -> Result<Self, Error> {
        if !building
            && (matches!(bunch.name.as_str(), "." | "..") || bunch.name.contains(['/', ':', '\0']))
        {
            return Err(invalid("/", "invalid_structure"));
        }
        validate_parameters("/", &bunch.parameters, building)?;
        let mut engine = Self {
            instance: identity::instance()?,
            last_serial: 0,
            last_generation: flows.len() as u64,
            slots: HashMap::new(),
            bunch,
            nodes: Vec::new(),
            index: HashMap::new(),
            timed: Vec::new(),
            flow_minutes: HashMap::new(),
            service: ServiceState::default(),
            journal: Default::default(),
            last_attempt: 0,
            round: None,
            pending: None,
            outer_actions: vec![],
            observations: None,
            effects: None,
            incomplete_claims: false,
        };
        for (number, flow) in flows.into_iter().enumerate() {
            engine.insert(flow, None, (number + 1) as u64, building)?;
        }
        observe(BuildStep::Layout);
        engine.bind_from(0, building, observe)?;
        Ok(engine)
    }

    /// The trusted builder may have deeper nesting than the public JSON
    /// schema. A flat preorder import avoids interpreter and parser recursion.
    pub fn append_preorder(&mut self, rows: Vec<(Option<usize>, Spec)>) -> Result<(), Error> {
        self.install_preorder(rows, true)
    }

    fn install_preorder(
        &mut self,
        rows: Vec<(Option<usize>, Spec)>,
        local: bool,
    ) -> Result<(), Error> {
        self.require_control()?;
        if !self.nodes.is_empty() {
            return Err(Error::State("preorder import requires an empty candidate"));
        }
        let mut ancestors = Vec::new();
        for (parent, spec) in rows {
            let id = self.nodes.len();
            if !spec.children.is_empty() {
                return Err(Error::State("non-flat preorder import"));
            }
            while ancestors.last().copied() != parent {
                let prev: usize = ancestors
                    .pop()
                    .ok_or(Error::State("invalid preorder parent"))?;
                self.nodes[prev].end = id;
            }
            if let Some(p) = parent {
                if self.nodes[p].kind().is_task() {
                    return Err(Error::State("invalid preorder parent"));
                }
                self.nodes[p].child_counts[Status::Unknown as usize] += 1;
            } else {
                self.last_generation += 1;
            }
            self.insert(spec, parent, self.last_generation, local)?;
            ancestors.push(id);
        }
        for id in ancestors {
            self.nodes[id].end = self.nodes.len();
        }
        self.bind_from(0, local, &mut |_| {})
    }

    pub fn preorder_keys(&self) -> impl Iterator<Item = NodeKey> + '_ {
        (0..self.nodes.len()).map(|id| self.key_at(id))
    }

    fn insert(
        &mut self,
        mut spec: Spec,
        parent: Option<Id>,
        generation: u64,
        local: bool,
    ) -> Result<(), Error> {
        let path = format!(
            "{}/{}",
            parent.map(|p| self.nodes[p].path.as_str()).unwrap_or(""),
            spec.name
        );
        if spec.name.is_empty()
            || matches!(spec.name.as_str(), "." | "..")
            || spec.name.contains(['/', '\0'])
            // Local Python display names may include colons. Definition
            // imports still reserve them for attribute references.
            || (!local && spec.name.contains(':'))
            || !spec.flows.is_empty()
            || (spec.type_id != Kind::Shell && spec.script_path.is_some())
        {
            return Err(invalid(&path, "invalid_structure"));
        }
        validate_parameters(&path, &spec.user_parameters, local)?;
        if spec.trigger.as_deref() == Some("") || spec.complete_trigger.as_deref() == Some("") {
            return Err(invalid(&path, "empty_trigger"));
        }
        if !matches!(spec.default_node_status, Status::Queued | Status::Complete) {
            return Err(invalid(&path, "invalid_default"));
        }
        match (parent, spec.type_id) {
            (None, Kind::Flow) | (Some(_), Kind::Container) => {}
            (Some(_), Kind::Task | Kind::Shell) if spec.children.is_empty() => {}
            _ => return Err(invalid(&path, "unsupported_node")),
        }
        let id = self.nodes.len();
        let children = std::mem::take(&mut spec.children);
        let mut limits = BTreeMap::new();
        for item in &spec.limits {
            if item.name.is_empty()
                || limits
                    .insert(item.name.clone(), Limit::new(item.limit))
                    .is_some()
            {
                return Err(invalid(&path, "invalid_limit"));
            }
        }
        let mut names = std::collections::HashSet::new();
        if spec
            .events
            .iter()
            .any(|v| v.name.is_empty() || !names.insert(&v.name))
        {
            return Err(invalid(&path, "invalid_event"));
        }
        names.clear();
        if spec
            .meters
            .iter()
            .any(|v| v.name.is_empty() || v.min_value > v.max_value || !names.insert(&v.name))
        {
            return Err(invalid(&path, "invalid_meter"));
        }
        let minutes = calendar::minutes(&path, &spec.times)?;
        let repeat = calendar::repeat(&path, spec.repeat.as_ref())?;
        self.last_serial = self
            .last_serial
            .checked_add(1)
            .ok_or(Error::State("node identity exhausted"))?;
        self.nodes.push(Node {
            serial: self.last_serial,
            minutes,
            runtime: Runtime {
                status: Status::Unknown,
                repeat,
                events: spec.events.iter().map(|v| v.initial_value).collect(),
                meters: spec.meters.iter().map(|v| v.min_value).collect(),
                time_free: vec![false; spec.times.len()],
                generated: Default::default(),
                execution: Execution::default(),
                task_generation: None,
                complete_triggered: false,
                suspended: spec.initially_suspended,
                free_trigger: false,
                free_complete_trigger: false,
                flow_state: (spec.type_id == Kind::Flow).then(Box::default),
                limits,
            },
            path,
            spec,
            parent,
            flow: parent.map(|p| self.nodes[p].flow).unwrap_or(id),
            end: id + 1,
            generation,
            trigger: OnceLock::new(),
            complete: OnceLock::new(),
            resources: Vec::new(),
            unresolved: false,
            child_counts: [0; 6],
        });
        self.nodes[id].child_counts[Status::Unknown as usize] = children.len();
        for child in children {
            self.insert(child, Some(id), generation, local)?;
        }
        self.nodes[id].end = self.nodes.len();
        Ok(())
    }

    fn bind_from(
        &mut self,
        first: Id,
        building: bool,
        observe: &mut impl FnMut(BuildStep),
    ) -> Result<(), Error> {
        self.index.reserve(self.nodes.len() - first);
        self.slots.reserve(self.nodes.len() - first);
        for (id, node) in self.nodes.iter().enumerate().skip(first) {
            match self.index.entry(node.path.clone()) {
                std::collections::hash_map::Entry::Occupied(_) => {
                    return Err(invalid(&node.path, "duplicate_name"));
                }
                std::collections::hash_map::Entry::Vacant(entry) => {
                    entry.insert(id);
                }
            }
            self.slots.insert(node.serial, id);
        }
        observe(BuildStep::Index);
        for id in first..self.nodes.len() {
            let node = &self.nodes[id];
            let trigger = self.compile(id, node.spec.trigger.as_deref())?;
            let complete = self.compile(id, node.spec.complete_trigger.as_deref())?;
            self.nodes[id].trigger = trigger.map(OnceLock::from).unwrap_or_default();
            self.nodes[id].complete = complete.map(OnceLock::from).unwrap_or_default();
        }
        observe(BuildStep::Expressions);
        self.bind_resources(first, building)?;
        for (id, node) in self.nodes.iter().enumerate().skip(first) {
            if !node.minutes.is_empty() {
                self.timed.push(id);
                self.flow_minutes
                    .entry(node.flow)
                    .or_default()
                    .extend(&node.minutes);
            }
        }
        observe(BuildStep::Resources);
        Ok(())
    }

    fn bind_resources(&mut self, first: Id, building: bool) -> Result<(), Error> {
        for id in first..self.nodes.len() {
            let node = &self.nodes[id];
            let mut needs = Vec::new();
            let mut unresolved = node.parent.is_some_and(|p| self.nodes[p].unresolved);
            let mut declared = std::collections::HashSet::new();
            for need in &node.spec.in_limits {
                let bad = || invalid(&node.path, "invalid_limit");
                if need.tokens == 0
                    || need.limit_name.is_empty()
                    || need.node_path.as_deref().is_some_and(|p| {
                        p.is_empty()
                            || p.ends_with('/')
                            || p.contains("//")
                            || p.contains([':', '\0'])
                    })
                    || !declared.insert((&need.node_path, &need.limit_name))
                {
                    return Err(bad());
                }
                let owner = match &need.node_path {
                    Some(path) => self
                        .resolve(id, path)
                        .ok()
                        .filter(|&p| self.nodes[p].runtime.limits.contains_key(&need.limit_name)),
                    None => std::iter::successors(Some(id), |&i| self.nodes[i].parent)
                        .find(|&p| self.nodes[p].runtime.limits.contains_key(&need.limit_name)),
                };
                let owner = owner.map(Some).or_else(|| {
                    need.node_path
                        .as_deref()
                        .is_some_and(|p| {
                            p.strip_prefix('/') == Some(self.bunch.name.as_str())
                                && !self.index.contains_key(p)
                                && self.bunch.limits.contains_key(&need.limit_name)
                        })
                        .then_some(None)
                });
                let Some(owner) = owner else {
                    if building {
                        unresolved = true;
                        continue;
                    }
                    if let Some(path) = &need.node_path {
                        self.resolve(id, path)?;
                    }
                    return Err(bad());
                };
                let limit = &self.pools(owner)[&need.limit_name];
                if !building && need.tokens > limit.capacity {
                    return Err(invalid(&node.path, "invalid_reference"));
                }
                needs.push((owner, need.limit_name.clone(), need.tokens));
            }
            // Local claims take precedence over inherited claims for the same resource.
            if let Some(p) = node.parent {
                needs.extend(self.nodes[p].resources.iter().cloned());
            }
            let mut seen = std::collections::HashSet::new();
            needs.retain(|(owner, name, _)| seen.insert((*owner, name.clone())));
            self.nodes[id].resources = needs;
            self.nodes[id].unresolved = unresolved;
        }

        Ok(())
    }

    fn resolve(&self, id: Id, name: &str) -> Result<Id, Error> {
        let owner = &self.nodes[id];
        let bad = || invalid(owner.path(), "unresolved_reference");
        if name.starts_with('/') {
            return self.index.get(name).copied().ok_or_else(bad);
        }
        let mut cursor = owner.parent;
        for segment in name.split('/') {
            match segment {
                "." => {}
                "" => return Err(bad()),
                ".." => cursor = Some(self.nodes[cursor.ok_or_else(bad)?].parent.ok_or_else(bad)?),
                other => {
                    let parent = cursor.map_or("", |p| self.nodes[p].path());
                    cursor = Some(
                        *self
                            .index
                            .get(&format!("{parent}/{other}"))
                            .ok_or_else(bad)?,
                    );
                }
            }
        }
        cursor.ok_or_else(bad)
    }

    pub fn find_relative(&self, owner: &str, name: &str) -> Result<&Node, Error> {
        Ok(&self.nodes[self.resolve(self.id(owner)?, name)?])
    }

    pub fn parameter(&self, path: &str, name: &str) -> Result<Option<&Value>, Error> {
        let mut cursor = Some(self.id(path)?);
        while let Some(id) = cursor {
            let node = &self.nodes[id];
            if let Some(v) = node.local_parameter(name) {
                return Ok(Some(v));
            }
            cursor = node.parent;
        }
        Ok(self
            .bunch
            .parameters
            .iter()
            .find(|p| p.name == name)
            .map(|p| &p.value))
    }

    pub fn nodes(&self) -> impl Iterator<Item = &Node> {
        self.nodes.iter()
    }
    fn id(&self, path: &str) -> Result<Id, Error> {
        self.index
            .get(path)
            .copied()
            .ok_or_else(|| Error::NotFound(path.into()))
    }
    pub fn node(&self, path: &str) -> Result<&Node, Error> {
        Ok(&self.nodes[self.id(path)?])
    }
    fn started(&self, id: Id) -> bool {
        self.flow_state(id).begun
    }
    pub fn begin_flow(&mut self, path: &str) -> Result<(), Error> {
        self.begin_selected(Some(path), false)
    }

    pub fn begin(&mut self) -> Result<(), Error> {
        self.begin_selected(None, false)
    }

    /// Begin validates the full selection before the first reset. Force
    /// permits previously begun flows, never an unresolved launch.
    pub fn begin_selected(&mut self, flow: Option<&str>, force: bool) -> Result<(), Error> {
        self.require_control()?;
        let (start, end) = self.check_begin(flow, force)?;
        self.begin_range(start, end);
        Ok(())
    }

    /// Start exactly these flows, in tree order, after checking every root.
    /// The selection may omit other flows that are already running.
    pub fn begin_flows(&mut self, paths: &[&str], force: bool) -> Result<(), Error> {
        self.require_control()?;
        if paths.is_empty() {
            return Err(Error::State("empty flow selection"));
        }
        let mut ranges = BTreeSet::new();
        for &path in paths {
            if !ranges.insert(self.check_begin(Some(path), force)?) {
                return Err(Error::State("duplicate flow"));
            }
        }
        for (start, end) in ranges {
            self.begin_range(start, end);
        }
        Ok(())
    }

    fn check_begin(&self, flow: Option<&str>, force: bool) -> Result<(Id, Id), Error> {
        let (start, end) = if let Some(path) = flow {
            let id = self.id(path)?;
            if self.nodes[id].kind() != Kind::Flow {
                return Err(Error::State("expected flow"));
            }
            (id, self.nodes[id].end)
        } else {
            (0, self.nodes.len())
        };
        if !force
            && self.nodes[start..end]
                .iter()
                .any(|n| n.runtime.flow_state.as_deref().is_some_and(|f| f.begun))
        {
            return Err(Error::State("already begun"));
        }
        self.check_reset(start, end)?;
        Ok((start, end))
    }

    fn begin_range(&mut self, start: Id, end: Id) {
        let mut id = start;
        while id < end {
            let state = self.flow_state_mut(id);
            state.begun = true;
            state.calendar = CalendarState::default();
            state.observed_minute = None;
            self.journal.scheduling.definition = true;
            self.changed(id, Fields::RUNTIME);
            self.reset_subtree(id, true);
            id = self.nodes[id].end;
        }
    }
}
