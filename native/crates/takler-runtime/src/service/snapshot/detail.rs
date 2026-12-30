//! Fixed-version public details. This projection never serializes a Spec,
//! private execution details, task inputs or service implementation objects.
use super::{Snapshot, owner};
use serde::Serialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::io::{self, Write};
use takler_core::{Error, FrozenNode, Kind, Status};

pub(crate) const DETAIL_LIMIT: usize = 16 * 1024 * 1024;
pub(crate) const CHUNK_SIZE: usize = 64 * 1024;
const TOO_LARGE: Error = Error::State("snapshot detail exceeds 16 MiB");
const BOUNDS: Error = Error::State("invalid detail chunk");

pub(super) struct Encoded {
    path: String,
    pub(super) text: String,
    digest: String,
}

#[derive(Default)]
struct Bounded(Vec<u8>);
impl Write for Bounded {
    fn write(&mut self, slice: &[u8]) -> io::Result<usize> {
        if slice.len() > DETAIL_LIMIT - self.0.len() {
            return Err(io::ErrorKind::FileTooLarge.into());
        }
        self.0.extend_from_slice(slice);
        Ok(slice.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[derive(Serialize)]
struct Parameter<'a> {
    name: &'a str,
    redacted: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    value: Option<&'a takler_core::Value>,
}

#[derive(Serialize)]
struct Source<'a> {
    path: &'a str,
    user: Vec<Parameter<'a>>,
}

#[derive(Serialize)]
struct Detail<'a> {
    path: &'a str,
    definition: Value,
    parameters: Vec<Source<'a>>,
    runtime: Value,
    artifacts: Value,
    service: Value,
}

impl Snapshot {
    fn parameters_of<'a>(&self, node: &'a FrozenNode) -> Source<'a> {
        let user = node
            .spec
            .user_parameters
            .iter()
            .map(|p| {
                let selected = self.parameters.contains(&p.name);
                Parameter {
                    name: &p.name,
                    redacted: !selected,
                    value: selected.then_some(&p.value),
                }
            })
            .collect();
        Source {
            path: &node.path,
            user,
        }
    }

    fn project<'a>(&'a self, node: &'a FrozenNode) -> Result<Detail<'a>, Error> {
        let spec = &node.spec;
        let rt = &node.runtime;
        let execution = &rt.execution;
        let attempt_id = execution
            .details
            .as_ref()
            .and_then(|d| d.attempt_id.as_deref());
        let mut parameters = vec![self.parameters_of(node)];
        let mut ancestor = node.path.as_ref();
        let mut paused = rt.suspended.then_some(ancestor);
        while let Some((parent, _)) = ancestor.rsplit_once('/') {
            if parent.is_empty() {
                break;
            }
            let source = self.authorized(parent)?;
            if source.runtime.suspended && paused.is_none() {
                paused = Some(parent)
            }
            if !source.spec.user_parameters.is_empty() {
                parameters.push(self.parameters_of(source))
            }
            ancestor = parent;
        }
        let flow = self.authorized(owner(&node.path))?;
        let begun = flow.runtime.flow_state.as_ref().is_some_and(|f| f.begun);
        let check = self.facts.get(&node.path);
        let wait = if !matches!(rt.status, Status::Unknown | Status::Queued) {
            None
        } else if self.recovering {
            Some("recovery")
        } else if !self.tree.service.running() {
            Some("halted")
        } else if !begun {
            Some("begin")
        } else if paused.is_some() {
            Some("suspended")
        } else {
            check.map(|c| c.reason).filter(|why| !why.is_empty())
        };
        let events = spec
            .events
            .iter()
            .zip(&rt.events)
            .map(|(e, v)| (&e.name, v))
            .collect::<std::collections::BTreeMap<_, _>>();
        let meters = spec
            .meters
            .iter()
            .zip(&rt.meters)
            .map(|(m, v)| (&m.name, v))
            .collect::<std::collections::BTreeMap<_, _>>();
        let limits = spec
            .limits
            .iter()
            .map(|l| (&l.name, rt.current_tokens(&l.name)))
            .collect::<std::collections::BTreeMap<_, _>>();
        // A trigger or limit name can disclose a different flow. A scoped
        // reader sees that such a constraint exists without the expression.
        let global = self.scope.is_none();
        let implementation = spec
            .extension
            .as_ref()
            .map(|e| e.type_id.as_str())
            .or(spec.script_path.as_deref());
        let artifacts = if spec.type_id == Kind::Shell
            && let Some(id) = attempt_id
        {
            json!({"job":format!("{id}/job"),"output":format!("{id}/job.out")})
        } else {
            Value::Null
        };
        Ok(Detail {
            path: &node.path,
            definition: json!({"type_id":spec.type_id,"implementation":implementation,
                "initially_suspended":spec.initially_suspended,"max_tries":spec.max_tries,
                "trigger":global.then_some(&spec.trigger), "complete_when":global.then_some(&spec.complete_trigger),
                "has_trigger":spec.trigger.is_some(),"has_completion":spec.complete_trigger.is_some(),
                "times":spec.times,"repeat":spec.repeat,"events":spec.events,"meters":spec.meters,
                "limits":spec.limits,"needs":global.then_some(&spec.in_limits),"needs_count":spec.in_limits.len()}),
            parameters,
            runtime: json!({"state":rt.status,"suspended":rt.suspended,"paused_at":paused,"waiting_for":wait,
                "attempt_id":attempt_id,"try_no":execution.try_no,
                "submitted":execution.submitted,"started":execution.started,"ended":execution.ended,
                "submission_unknown":execution.unknown.is_some(),"begun":begun,
                "repeat":rt.repeat_value(),"completed_by_condition":rt.complete_triggered,
                "free_trigger":rt.free_trigger,"free_complete_trigger":rt.free_complete_trigger,
                "time_free":rt.time_free,"events":events,"meters":meters,"limits":limits,"observation":check}),
            artifacts,
            service: json!({"running":self.tree.service.running(),"recovering":self.recovering,
                "halt_causes":self.tree.service.causes()}),
        })
    }

    pub(super) fn encode(&self, node: &FrozenNode) -> Result<String, Error> {
        let mut out = Bounded::default();
        serde_json::to_writer(&mut out, &self.project(node)?).map_err(|_| TOO_LARGE)?;
        String::from_utf8(out.0).map_err(|_| Error::State("invalid snapshot encoding"))
    }

    /// The caller thread encodes at most one bounded node per request. A
    /// lease caches a single node so sequential chunks need no re-encoding.
    pub fn detail_chunk(&self, path: &str, start: usize, limit: usize) -> Result<Value, Error> {
        if !(4..=CHUNK_SIZE).contains(&limit) || start >= DETAIL_LIMIT {
            return Err(BOUNDS);
        }
        let node = self.authorized(path)?;
        let mut cached = self
            .cached
            .lock()
            .map_err(|_| Error::State("snapshot unavailable"))?;
        if !cached.as_ref().is_some_and(|c| c.path == path) {
            *cached = None;
            let text = self.encode(node)?;
            let digest = format!("{:x}", Sha256::digest(text.as_bytes()));
            *cached = Some(Encoded {
                path: path.into(),
                text,
                digest,
            });
        }
        let blob = cached.as_ref().unwrap();
        let text = &blob.text;
        if start >= text.len() || !text.is_char_boundary(start) {
            return Err(BOUNDS);
        }
        let mut end = text.len().min(start + limit);
        while !text.is_char_boundary(end) {
            end -= 1
        }
        Ok(
            json!({"stamp":self.stamp(),"path":path,"total_bytes":text.len(),"sha256":blob.digest,
            "start":start,"data":&text[start..end],"next":(end<text.len()).then_some(end)}),
        )
    }
}
