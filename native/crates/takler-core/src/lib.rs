//! Deterministic scheduling operations with explicit inputs and no external I/O.
#![forbid(unsafe_code)]

mod execution;
mod model;
pub use execution::{Execution, Report};
mod schedule;
use model::Limit;
pub use model::{Definition, Kind, Spec, Status};
use std::collections::{BTreeMap, HashMap};

/// Internal indices are local to one definition. Public operations use paths.
type Id = usize;

#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    Definition { path: String, reason: &'static str },
    NotFound(String),
    State(&'static str),
    AttemptMismatch,
    ConflictingTaskId,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Definition { path, reason } => write!(f, "{reason} at {path}"),
            Self::NotFound(path) => write!(f, "node not found at {path}"),
            Self::State(message) => f.write_str(message),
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

#[derive(Debug)]
pub struct Node {
    path: String,
    spec: Spec,
    status: Status,
    parent: Option<Id>,
    generation: u64,
    execution: Execution,
    prerequisites: Vec<Id>,
    resources: Vec<(Id, String, u32)>,
    limits: BTreeMap<String, Limit>,
    child_counts: [usize; 6],
}

impl Node {
    pub fn capacity(&self, name: &str) -> Option<u32> {
        self.limits.get(name).map(|limit| limit.capacity)
    }
    pub fn path(&self) -> &str {
        &self.path
    }
    pub fn status(&self) -> Status {
        self.status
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
    nodes: Vec<Node>,
    index: HashMap<String, Id>,
    begun: bool,
    last_attempt: u64,
}

impl Engine {
    pub fn new(definition: Definition) -> Result<Self, Error> {
        if definition.kind != "takler.definition" || definition.schema_version != 1 {
            return Err(invalid("/", "unsupported_version"));
        }
        let mut root = definition.root;
        let flow = match root.type_id {
            Kind::Bunch
                if root.flows.len() == 1 && root.children.is_empty() && !root.has_attributes() =>
            {
                root.flows.pop().unwrap()
            }
            Kind::Flow => root,
            _ => return Err(invalid("/", "unsupported_root")),
        };
        let mut engine = Self {
            nodes: Vec::new(),
            index: HashMap::new(),
            begun: false,
            last_attempt: 0,
        };
        engine.insert(flow, None, 1)?;
        engine.bind()?;
        Ok(engine)
    }

    fn insert(&mut self, mut spec: Spec, parent: Option<Id>, generation: u64) -> Result<(), Error> {
        let path = format!(
            "{}/{}",
            parent.map(|p| self.nodes[p].path.as_str()).unwrap_or(""),
            spec.name
        );
        if spec.name.is_empty()
            || matches!(spec.name.as_str(), "." | "..")
            || spec.name.contains(['/', ':', '\0'])
            || !spec.flows.is_empty()
        {
            return Err(invalid(&path, "invalid_structure"));
        }
        match (parent, spec.type_id) {
            (None, Kind::Flow) if spec.trigger.is_none() && spec.in_limits.is_empty() => {}
            (Some(_), Kind::Task) if spec.children.is_empty() && spec.limits.is_empty() => {}
            _ => return Err(invalid(&path, "unsupported_node")),
        }
        let id = self.nodes.len();
        if self.index.insert(path.clone(), id).is_some() {
            return Err(invalid(&path, "duplicate_name"));
        }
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
        self.nodes.push(Node {
            path,
            spec,
            status: Status::Unknown,
            parent,
            generation,
            execution: Execution::default(),
            prerequisites: Vec::new(),
            resources: Vec::new(),
            limits,
            child_counts: [0; 6],
        });
        for child in children {
            self.insert(child, Some(id), generation)?;
        }
        Ok(())
    }

    fn bind(&mut self) -> Result<(), Error> {
        for id in 0..self.nodes.len() {
            let node = &self.nodes[id];
            let mut dependencies = Vec::new();
            if let Some(expression) = &node.spec.trigger {
                for term in expression.split(" and ") {
                    let name = term
                        .strip_prefix("./")
                        .and_then(|s| s.strip_suffix(" == complete"))
                        .filter(|s| !s.contains([' ', '/']))
                        .ok_or_else(|| invalid(&node.path, "unsupported_trigger"))?;
                    let path = format!("{}/{}", self.nodes[node.parent.unwrap()].path, name);
                    dependencies.push(
                        *self
                            .index
                            .get(&path)
                            .ok_or_else(|| invalid(&node.path, "unresolved_reference"))?,
                    );
                }
            }
            let mut needs = Vec::new();
            for need in &node.spec.in_limits {
                let owner = node
                    .parent
                    .ok_or_else(|| invalid(&node.path, "invalid_limit"))?;
                if need.node_path.is_some()
                    || need.tokens == 0
                    || !self.nodes[owner].limits.contains_key(&need.limit_name)
                    || needs.iter().any(|(_, name, _)| name == &need.limit_name)
                {
                    return Err(invalid(&node.path, "invalid_limit"));
                }
                needs.push((owner, need.limit_name.clone(), need.tokens));
            }
            self.nodes[id].prerequisites = dependencies;
            self.nodes[id].resources = needs;
        }
        Ok(())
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
    pub fn begin(&mut self) -> Result<(), Error> {
        if self.begun {
            return Err(Error::State("already begun"));
        }
        for id in 0..self.nodes.len() {
            self.nodes[id].status = Status::Queued;
            if let Some(p) = self.nodes[id].parent {
                self.nodes[p].child_counts[Status::Queued as usize] += 1;
            }
        }
        self.begun = true;
        Ok(())
    }
}
