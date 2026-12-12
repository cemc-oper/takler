use serde::{Deserialize, Serialize};

/// Ordering is the parent aggregation priority.
#[derive(Clone, Copy, Debug, PartialOrd, Ord, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Status {
    Unknown,
    Complete,
    Queued,
    Submitted,
    Active,
    Aborted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
pub enum Kind {
    #[serde(rename = "takler.bunch")]
    Bunch,
    #[serde(rename = "takler.flow")]
    Flow,
    #[serde(rename = "takler.task")]
    Task,
    #[serde(rename = "takler.container")]
    Container,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Definition {
    pub kind: String,
    pub schema_version: u32,
    pub root: Spec,
}

/// Only the supported subset of a validated DefinitionDocument v1 is admitted.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub name: String,
    pub type_id: Kind,
    #[serde(default)]
    pub flows: Vec<Spec>,
    #[serde(default)]
    pub children: Vec<Spec>,
    #[serde(default)]
    pub user_parameters: Vec<Parameter>,
    #[serde(default = "queued")]
    pub default_node_status: Status,
    pub trigger: Option<String>,
    pub complete_trigger: Option<String>,
    pub repeat: Option<crate::calendar::RepeatSpec>,
    #[serde(default)]
    pub times: Vec<crate::calendar::TimeSpec>,
    #[serde(default)]
    pub events: Vec<Event>,
    #[serde(default)]
    pub meters: Vec<Meter>,
    #[serde(default)]
    pub limits: Vec<LimitSpec>,
    #[serde(default)]
    pub in_limits: Vec<Need>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Event {
    pub name: String,
    #[serde(default)]
    pub initial_value: bool,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Meter {
    pub name: String,
    pub min_value: i64,
    pub max_value: i64,
}

fn queued() -> Status {
    Status::Queued
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(untagged)]
pub enum Value {
    Bool(bool),
    Integer(i64),
    Float(f64),
    Text(String),
    Null,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Parameter {
    pub name: String,
    pub value: Value,
}

impl Spec {
    pub(crate) fn has_attributes(&self) -> bool {
        self.repeat.is_some()
            || !self.times.is_empty()
            || self.trigger.is_some()
            || self.complete_trigger.is_some()
            || !self.events.is_empty()
            || !self.meters.is_empty()
            || !self.limits.is_empty()
            || !self.in_limits.is_empty()
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LimitSpec {
    pub name: String,
    pub limit: u32,
}
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Need {
    pub limit_name: String,
    pub node_path: Option<String>,
    #[serde(default = "one")]
    pub tokens: u32,
}
fn one() -> u32 {
    1
}

#[derive(Debug)]
pub(crate) struct Limit {
    pub capacity: u32,
    pub used: u32,
    pub holders: std::collections::BTreeMap<super::Id, u32>,
}
impl Limit {
    pub fn new(capacity: u32) -> Self {
        Self {
            capacity,
            used: 0,
            holders: Default::default(),
        }
    }
}
