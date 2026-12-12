//! Validate attempt bindings and reconstruct resource ownership from the
//! private v3 runtime. Password values stay with the trusted host.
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
