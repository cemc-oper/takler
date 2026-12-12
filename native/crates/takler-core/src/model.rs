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
    #[serde(rename = "takler.shell")]
    Shell,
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

impl Kind {
    pub fn is_task(self) -> bool {
        matches!(self, Self::Task | Self::Shell)
    }
}

/// Only a trusted host can attach a registered codec to a validated shape.
/// The scheduler never interprets extension bytes or imports a Python class.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Extension {
    pub type_id: String,
    pub data: Vec<u8>,
}

#[derive(Debug, Default, Clone)]
pub struct Bunch {
    pub name: String,
    pub parameters: Vec<Parameter>,
    pub extension: Option<Extension>,
}

fn empty_data<'de, D: serde::Deserializer<'de>>(d: D) -> Result<(), D::Error> {
    let data = std::collections::BTreeMap::<String, serde::de::IgnoredAny>::deserialize(d)?;
    if !data.is_empty() {
        return Err(serde::de::Error::custom("unexpected type_data"));
    }
    Ok(())
}

/// Builtin scheduling shape from a validated DefinitionDocument v1.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub name: String,
    pub type_id: Kind,
    pub script_path: Option<String>,
    #[serde(skip)]
    pub extension: Option<Box<Extension>>,
    #[serde(default, deserialize_with = "empty_data")]
    pub type_data: (),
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
    pub fn register(&mut self, type_id: String, data: Vec<u8>) -> Result<(), crate::Error> {
        if !type_id.contains('.')
            || type_id.starts_with("takler.")
            || self.extension.is_some()
            || self.type_id == Kind::Shell
        {
            return Err(crate::invalid(&self.name, "invalid_registration"));
        }
        self.extension = Some(Box::new(Extension { type_id, data }));
        Ok(())
    }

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
