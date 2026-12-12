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
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Definition {
    pub kind: String,
    pub schema_version: u32,
    pub root: Spec,
}

/// Only the supported subset of a validated DefinitionDocument v1 is admitted.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub name: String,
    pub type_id: Kind,
    #[serde(default)]
    pub flows: Vec<Spec>,
    #[serde(default)]
    pub children: Vec<Spec>,
    pub trigger: Option<String>,
    #[serde(default)]
    pub limits: Vec<LimitSpec>,
    #[serde(default)]
    pub in_limits: Vec<Need>,
}

impl Spec {
    pub(crate) fn has_attributes(&self) -> bool {
        self.trigger.is_some() || !self.limits.is_empty() || !self.in_limits.is_empty()
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LimitSpec {
    pub name: String,
    pub limit: u32,
}
#[derive(Debug, Deserialize)]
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
