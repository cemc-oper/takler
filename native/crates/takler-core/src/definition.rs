//! Preserve field presence for kind-specific validation, including empty arrays
//! and explicit nulls. The host validates registered extensions separately.
use crate::{
    Kind, Spec, Status,
    calendar::{RepeatSpec, TimeSpec},
    model::{Event, LimitSpec, Meter, Need, Parameter},
};
use serde::{Deserialize, Deserializer};

fn present<'de, T: Deserialize<'de>, D: Deserializer<'de>>(d: D) -> Result<Option<T>, D::Error> {
    T::deserialize(d).map(Some)
}

fn empty_data<'de, D: Deserializer<'de>>(d: D) -> Result<Option<()>, D::Error> {
    let data = std::collections::BTreeMap::<String, serde::de::IgnoredAny>::deserialize(d)?;
    if !data.is_empty() {
        return Err(serde::de::Error::custom("unexpected type_data"));
    }
    Ok(Some(()))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct WireSpec {
    name: String,
    type_id: Kind,
    #[serde(default)]
    user_parameters: Vec<Parameter>,
    #[serde(default, deserialize_with = "present")]
    flows: Option<Vec<Spec>>,
    #[serde(default, deserialize_with = "present")]
    children: Option<Vec<Spec>>,
    #[serde(default, deserialize_with = "empty_data")]
    type_data: Option<()>,
    #[serde(default, deserialize_with = "present")]
    script_path: Option<Option<String>>,
    #[serde(default, deserialize_with = "present")]
    default_node_status: Option<Status>,
    #[serde(default, deserialize_with = "present")]
    initially_suspended: Option<bool>,
    #[serde(default, deserialize_with = "present")]
    max_tries: Option<u16>,
    #[serde(default, deserialize_with = "present")]
    trigger: Option<Option<String>>,
    #[serde(default, deserialize_with = "present")]
    complete_trigger: Option<Option<String>>,
    #[serde(default, deserialize_with = "present")]
    repeat: Option<Option<RepeatSpec>>,
    #[serde(default, deserialize_with = "present")]
    times: Option<Vec<TimeSpec>>,
    #[serde(default, deserialize_with = "present")]
    events: Option<Vec<Event>>,
    #[serde(default, deserialize_with = "present")]
    meters: Option<Vec<Meter>>,
    #[serde(default, deserialize_with = "present")]
    limits: Option<Vec<LimitSpec>>,
    #[serde(default, deserialize_with = "present")]
    in_limits: Option<Vec<Need>>,
}

impl TryFrom<WireSpec> for Spec {
    type Error = &'static str;
    fn try_from(w: WireSpec) -> Result<Self, Self::Error> {
        if w.type_id == Kind::Bunch {
            if w.children.is_some()
                || w.type_data.is_some()
                || w.default_node_status.is_some()
                || w.initially_suspended.is_some()
                || w.trigger.is_some()
                || w.complete_trigger.is_some()
                || w.repeat.is_some()
                || w.times.is_some()
                || w.events.is_some()
                || w.meters.is_some()
                || w.limits.is_some()
                || w.in_limits.is_some()
            {
                return Err("unsupported_root_attribute");
            }
        } else if w.flows.is_some() {
            return Err("unexpected flows");
        }
        if w.script_path.is_some() && w.type_id != Kind::Shell {
            return Err("unexpected script_path");
        }
        if let Some(limit) = w.max_tries
            && (limit == 0 || !w.type_id.is_task())
        {
            return Err("max_tries requires a task and a positive count");
        }
        Ok(Self {
            name: w.name,
            type_id: w.type_id,
            script_path: w.script_path.flatten(),
            extension: None,
            user_parameters: w.user_parameters,
            flows: w.flows.unwrap_or_default(),
            children: w.children.unwrap_or_default(),
            default_node_status: w.default_node_status.unwrap_or(Status::Queued),
            initially_suspended: w.initially_suspended.unwrap_or(false),
            max_tries: w.max_tries.unwrap_or(1),
            trigger: w.trigger.flatten(),
            complete_trigger: w.complete_trigger.flatten(),
            repeat: w.repeat.flatten(),
            times: w.times.unwrap_or_default(),
            events: w.events.unwrap_or_default(),
            meters: w.meters.unwrap_or_default(),
            limits: w.limits.unwrap_or_default(),
            in_limits: w.in_limits.unwrap_or_default(),
        })
    }
}
