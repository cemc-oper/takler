//! Validate attempt bindings and reconstruct resource ownership from the
//! private v3 runtime. Public diagnostics carry no credential material.
use crate::Status;
use std::collections::{HashMap, HashSet};

pub type Resource = (String, String);
pub type Requirements = HashMap<String, Vec<(Resource, u64)>>;
pub type Occupancy = HashMap<Resource, (u64, Vec<String>)>;

pub struct RecoveryTask {
    pub path: String,
    pub state: Status,
    pub generation: Option<String>,
    pub attempt: Option<String>,
    pub tried: bool,
}

pub fn validate_recovery(
    tasks: Vec<RecoveryTask>,
    flows: HashMap<String, Option<String>>,
    needs: Requirements,
    usage: Occupancy,
    mut credentials: HashMap<String, String>,
) -> Result<(), &'static str> {
    let mut expected: HashMap<&Resource, (u64, HashSet<&str>)> = HashMap::new();
    for t in &tasks {
        let path = t.path.as_str();
        let root = path
            .strip_prefix('/')
            .and_then(|p| p.find('/'))
            .map(|i| &path[..i + 1])
            .ok_or("invalid_runtime")?;
        if flows.get(root) != Some(&t.generation) {
            return Err("invalid_runtime");
        }
        if !t.state.holds_resources() {
            continue;
        }
        let attempt = t
            .attempt
            .as_deref()
            .filter(|id| !id.is_empty() && t.tried)
            .ok_or("invalid_runtime")?;
        if credentials
            .remove(path)
            .as_deref()
            .ok_or("invalid_runtime")?
            != attempt
        {
            return Err("invalid_secret");
        }
        let mut owner = path;
        let mut seen = HashSet::new();
        loop {
            if let Some(items) = needs.get(owner) {
                for (key, count) in items {
                    if !seen.insert(key) {
                        continue;
                    }
                    let (total, holders) = expected.entry(key).or_default();
                    *total = total.checked_add(*count).ok_or("invalid_runtime")?;
                    holders.insert(path);
                }
            }
            if owner == "/" {
                break;
            }
            let (parent, _) = owner.rsplit_once('/').ok_or("invalid_runtime")?;
            owner = if parent.is_empty() { "/" } else { parent };
        }
    }
    if !credentials.is_empty() {
        return Err("invalid_runtime");
    }
    for (key, (used, paths)) in &usage {
        let (total, holders) = expected.remove(key).unwrap_or_default();
        if used != &total
            || holders.len() != paths.len()
            || paths.iter().map(String::as_str).collect::<HashSet<_>>() != holders
        {
            return Err("invalid_runtime");
        }
    }
    if !expected.is_empty() {
        return Err("invalid_runtime");
    }
    Ok(())
}

impl crate::Engine {
    /// Final audit of the newly constructed arena after all host values and
    /// resource paths have been imported. The old service is still untouched.
    pub fn audit_recovery(
        &self,
        generations: &HashMap<String, String>,
        attempts: &HashMap<String, (String, String)>,
    ) -> Result<(), crate::Error> {
        use crate::{Error, HaltCause, Kind};
        use subtle::ConstantTimeEq;
        if !self.service.causes().contains(&HaltCause::Recovery)
            || self.preparing()
            || self.journal.is_dirty()
        {
            return Err(Error::State("uncommitted recovery"));
        }
        if self.nodes.len() != self.index.len() || self.nodes.len() != self.slots.len() {
            return Err(Error::State("invalid recovery index"));
        }
        let mut flows = 0;
        let mut active = 0;
        for (id, n) in self.nodes.iter().enumerate() {
            if self.index.get(n.path()) != Some(&id) || self.slot(self.key_at(id))? != id {
                return Err(Error::State("invalid recovery index"));
            }
            if n.unresolved
                || n.resources.iter().any(|(owner, name, amount)| {
                    self.pools(*owner)
                        .get(name)
                        .is_none_or(|limit| limit.capacity < *amount)
                })
                || n.spec.trigger.is_some() != n.trigger.get().is_some()
                || n.spec.complete_trigger.is_some() != n.complete.get().is_some()
            {
                return Err(Error::State("unresolved recovery dependency"));
            }
            let generation = self
                .flow_state(id)
                .definition_generation
                .as_ref()
                .filter(|value| !value.is_empty())
                .ok_or(Error::State("missing flow generation"))?;
            if n.kind() == Kind::Flow {
                flows += 1;
                if generations.get(n.path()) != Some(generation) {
                    return Err(Error::State("stale flow generation"));
                }
            }
            if !n.kind().is_task() {
                continue;
            }
            let r = &n.runtime;
            if r.task_generation.as_ref() != Some(generation) {
                return Err(Error::State("stale task generation"));
            }
            let e = &r.execution;
            let d = e.details.as_deref();
            let credential = d.and_then(|d| d.password.as_ref());
            if e.unknown.is_some() && r.status != Status::Submitted {
                return Err(Error::State("invalid submission state"));
            }
            if r.status.holds_resources() {
                active += 1;
                let attempt = d
                    .and_then(|d| d.attempt_id.as_ref())
                    .filter(|a| !a.is_empty())
                    .ok_or(Error::State("missing recovery attempt"))?;
                let (expected, saved) = attempts
                    .get(n.path())
                    .ok_or(Error::State("missing recovery credential"))?;
                if e.try_no == 0
                    || expected != attempt
                    || saved.is_empty()
                    || credential
                        .is_none_or(|p| !bool::from(p.expose().as_bytes().ct_eq(saved.as_bytes())))
                {
                    return Err(Error::State("invalid recovery attempt"));
                }
            } else if credential.is_some() {
                return Err(Error::State("stale recovery credential"));
            }
        }
        if active != attempts.len() || flows != generations.len() {
            return Err(Error::State("incomplete recovery index"));
        }
        self.audit_resources()
    }
}

#[test]
fn cross_flow_restoration_counts_nearest_reservation_once() {
    let key = ("/limits".to_owned(), "work".to_owned());
    let validate = |used, credential: &str| {
        validate_recovery(
            vec![RecoveryTask {
                path: "/f/a".into(),
                state: Status::Submitted,
                generation: Some("generation".into()),
                attempt: Some("job".into()),
                tried: true,
            }],
            HashMap::from([("/f".into(), Some("generation".into()))]),
            HashMap::from([
                ("/f".into(), vec![(key.clone(), 2)]),
                ("/f/a".into(), vec![(key.clone(), 1)]),
            ]),
            HashMap::from([(key.clone(), (used, vec!["/f/a".into()]))]),
            HashMap::from([("/f/a".into(), credential.into())]),
        )
    };
    assert_eq!(validate(1, "job"), Ok(()));
    assert_eq!(validate(2, "job"), Err("invalid_runtime"));
    assert_eq!(validate(1, "old"), Err("invalid_secret"));
}
