//! Ephemeral invalidations for live readers. This history is not replay or
//! a record of side effects. Each batch reads the latest value of every
//! touched node at a single immutable version, including check-only changes.

use super::{Service, Snapshot, owner, snapshot::PAGE_SIZE};
use crate::Handle;
use serde_json::{Value, json};
use std::collections::{BTreeMap, VecDeque};
use takler_core::{Error, Fields};

const RECORDS: usize = 131_072;
const BYTES: usize = 16 * 1024 * 1024;
pub(crate) const MAX_PATHS: usize = 32_768;

struct Mark {
    path: Box<str>,
    fields: Option<Fields>,
}

impl Mark {
    fn bytes(&self) -> usize {
        std::mem::size_of::<Self>() + self.path.len()
    }
}

#[derive(Default)]
pub(crate) struct Recent {
    tail: u64,
    bytes: usize,
    log: VecDeque<Mark>,
}

#[derive(Default)]
struct Hint {
    fields: Option<Fields>,
    observed: bool,
}

pub(crate) struct Delta {
    rows: Vec<(String, Hint)>,
    pub(crate) service: bool,
}

impl Recent {
    pub(crate) fn position(&self) -> u64 {
        self.tail
    }

    pub(crate) fn status(&self) -> Value {
        json!({"records":self.log.len(),"bytes":self.bytes,"capacity":RECORDS,"max_bytes":BYTES})
    }

    pub(super) fn add(&mut self, path: &str, fields: Option<Fields>) {
        let item = Mark {
            path: path.into(),
            fields,
        };
        self.tail += 1;
        self.bytes += item.bytes();
        self.log.push_back(item);
        while self.log.len() > RECORDS || self.bytes > BYTES {
            self.bytes -= self.log.pop_front().unwrap().bytes();
        }
    }

    /// Skip changes to unrelated flows, but never reconstruct a gap.
    pub(crate) fn since(
        &self,
        after: u64,
        scope: Option<&Handle>,
        limit: usize,
    ) -> Result<Delta, &'static str> {
        let count = self.tail.checked_sub(after).ok_or("position")?;
        if count > self.log.len() as u64 {
            return Err("history_lost");
        }
        let mut service = false;
        let mut rows: BTreeMap<&str, Hint> = BTreeMap::new();
        for entry in self.log.range(self.log.len() - count as usize..) {
            let path = &*entry.path;
            if path != "/" && scope.is_some_and(|h| h.path != owner(path)) {
                continue;
            }
            if entry.fields.is_some_and(|f| f.contains(Fields::STRUCTURE)) {
                return Err("structure");
            }
            if path == "/" {
                service = true;
                continue;
            }
            let hint = rows.entry(path).or_default();
            if let Some(fields) = entry.fields {
                hint.observed |= fields.contains(Fields::SUMMARY);
                hint.fields = Some(hint.fields.map_or(fields, |f| f | fields));
            } else {
                hint.observed = true;
            }
            if rows.len() > limit {
                return Err("too_many_paths");
            }
        }
        Ok(Delta {
            rows: rows.into_iter().map(|(k, v)| (k.into(), v)).collect(),
            service,
        })
    }
}

impl Service {
    pub(crate) fn current_scope(&self, scope: Option<&Handle>) -> bool {
        scope.is_none_or(|h| self.validate(h).is_ok())
    }
}

impl Delta {
    pub(crate) fn len(&self) -> usize {
        self.rows.len()
    }
    pub(crate) fn empty(&self) -> bool {
        self.rows.is_empty() && !self.service
    }

    pub(crate) fn page(&self, view: &Snapshot, start: usize, limit: usize) -> Result<Value, Error> {
        if !(1..=PAGE_SIZE).contains(&limit)
            || start > self.len()
            || start == self.len() && start != 0
        {
            return Err(Error::State("invalid change page"));
        }
        let end = (start + limit).min(self.len());
        let mut rows = Vec::with_capacity(end - start);
        let mut hints = Vec::with_capacity(end - start);
        for (path, change) in &self.rows[start..end] {
            rows.push(view.summary(view.authorized(path)?)?);
            let fields: Vec<_> = change.fields.into_iter().flat_map(Fields::groups).collect();
            hints.push(json!({"fields":fields,"observation":change.observed}));
        }
        Ok(
            json!({"stamp":view.stamp(),"start":start,"next":(end<self.len()).then_some(end),
                  "rows":rows,"hints":hints}),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn history_drops_complete_marks_and_never_replays_a_partial_gap() {
        let mut recent = Recent::default();
        let path = format!("/long/{}", "t".repeat(4000));
        let saved = recent.position();
        for _ in 0..5000 {
            recent.add(&path, None)
        }
        assert!(recent.bytes <= BYTES);
        assert!(matches!(recent.since(saved, None, 2), Err("history_lost")));
        let now = recent.position();
        assert!(recent.since(now, None, 2).unwrap().empty());
        assert!(matches!(recent.since(now + 1, None, 2), Err("position")));
        recent.add("/q/a", None);
        recent.add("/q/a", Some(Fields::PARAMETERS));
        recent.add("/q/b", Some(Fields::SUMMARY));
        assert!(matches!(recent.since(now, None, 1), Err("too_many_paths")));
        let current = recent.since(now, None, 2).unwrap();
        assert_eq!(current.len(), 2);
        assert!(current.rows[0].1.observed);
        assert_eq!(current.rows[0].1.fields, Some(Fields::PARAMETERS));
        recent.add("/", Some(Fields::STRUCTURE));
        assert!(matches!(recent.since(now, None, 2), Err("structure")));
    }
}
