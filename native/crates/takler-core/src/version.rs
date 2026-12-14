//! Immutable preorder index for service readers. Private execution data never
//! enters the public record type. Pure additions can share earlier rows.
use std::{collections::HashMap, sync::Arc};

const SHARD: usize = 256;

#[derive(Clone, Debug, PartialEq)]
pub struct PublicRecord {
    /// Opaque, validated bytes from the projection layer.
    pub summary: Arc<[u8]>,
    pub path: Arc<str>,
    pub node_kind: String,
    pub type_id: String,
    pub status: Status,
    pub suspended: bool,
    pub attempt_id: Option<String>,
    pub submission_unknown: bool,
    pub flow_generation: Option<String>,
}

use crate::Status;

impl PublicRecord {
    fn bytes(&self) -> usize {
        320 + self.summary.len()
            + self.path.len()
            + self.node_kind.len()
            + self.type_id.len()
            + self.attempt_id.as_ref().map_or(0, String::len)
            + self.flow_generation.as_ref().map_or(0, String::len)
    }
}

#[derive(Clone)]
pub struct ReadVersion {
    pub revision: u64,
    index: Arc<HashMap<Arc<str>, usize>>,
    shards: Vec<Arc<Vec<Arc<PublicRecord>>>>,
    pub retained: usize,
    pub changed: usize,
}

impl ReadVersion {
    pub fn new(revision: u64, rows: Vec<PublicRecord>) -> Result<Self, &'static str> {
        if rows.first().is_none_or(|r| r.path.as_ref() != "/") {
            return Err("missing root");
        }
        let mut result = Self {
            revision,
            changed: 0,
            index: Arc::new(HashMap::with_capacity(rows.len())),
            shards: Vec::new(),
            retained: 0,
        };
        result.extend(rows.into_iter())?;
        Ok(result)
    }

    /// The writer established that no earlier slot changed. Replace the
    /// Bunch row and append just the preorder of its new final Flow.
    pub fn append_flow(
        &self,
        revision: u64,
        rows: Vec<PublicRecord>,
        expected_len: usize,
    ) -> Result<Self, &'static str> {
        let mut rows = rows.into_iter();
        let root = rows.next().ok_or("missing root")?;
        if root.path.as_ref() != "/" || self.index.len() + rows.len() != expected_len {
            return Err("invalid append size or root");
        }
        let path = &rows.as_slice().first().ok_or("empty append")?.path;
        if path
            .rsplit_once('/')
            .is_none_or(|(parent, name)| !parent.is_empty() || name.is_empty())
        {
            return Err("invalid append root");
        }
        let prefix = format!("{path}/");
        if !rows.as_slice()[1..]
            .iter()
            .all(|r| r.path.starts_with(&prefix))
        {
            return Err("invalid append subtree");
        }
        let mut result = self.update(revision, vec![root])?;
        result.extend(rows)?;
        Ok(result)
    }

    fn extend(&mut self, rows: impl Iterator<Item = PublicRecord>) -> Result<(), &'static str> {
        let index = Arc::make_mut(&mut self.index);
        for row in rows {
            let i = index.len();
            if i > 0 {
                let parent = row.path.rsplit_once('/').ok_or("invalid path")?.0;
                if !index.contains_key(if parent.is_empty() { "/" } else { parent }) {
                    return Err("missing parent");
                }
            }
            if index.insert(row.path.clone(), i).is_some() {
                return Err("duplicate path");
            }
            self.retained += row.bytes();
            self.changed += 1;
            if i.is_multiple_of(SHARD) {
                self.shards.push(Arc::new(Vec::new()));
            }
            Arc::make_mut(&mut self.shards[i / SHARD]).push(Arc::new(row));
        }
        Ok(())
    }

    pub fn update(&self, revision: u64, rows: Vec<PublicRecord>) -> Result<Self, &'static str> {
        if revision < self.revision {
            return Err("revision regressed");
        }
        let mut result = self.clone();
        result.revision = revision;
        result.changed = 0;
        for mut row in rows {
            let i = *self.index.get(&row.path).ok_or("unknown path")?;
            let old = &result.shards[i / SHARD][i % SHARD];
            if **old == row {
                continue;
            }
            row.path = old.path.clone();
            result.retained = result.retained - old.bytes() + row.bytes();
            Arc::make_mut(&mut result.shards[i / SHARD])[i % SHARD] = Arc::new(row);
            result.changed += 1;
        }
        Ok(result)
    }

    pub fn get(&self, path: &str) -> Option<&PublicRecord> {
        self.index
            .get(path)
            .map(|i| self.shards[i / SHARD][i % SHARD].as_ref())
    }
    pub fn position(&self, path: &str) -> Option<usize> {
        self.index.get(path).copied()
    }

    pub fn at(&self, i: usize) -> Option<&PublicRecord> {
        self.shards.get(i / SHARD)?.get(i % SHARD).map(Arc::as_ref)
    }

    pub fn iter(&self) -> impl Iterator<Item = &PublicRecord> {
        self.shards.iter().flat_map(|s| s.iter().map(Arc::as_ref))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn row(path: &str) -> PublicRecord {
        PublicRecord {
            summary: vec![].into(),
            path: path.into(),
            node_kind: "task".into(),
            type_id: "t".into(),
            status: Status::Queued,
            suspended: false,
            attempt_id: None,
            submission_unknown: false,
            flow_generation: None,
        }
    }

    #[test]
    fn appended_flow_matches_rebuild_and_isolates_failed_updates() {
        let mut input = vec![row("/")];
        input.extend((0..SHARD).map(|i| row(&format!("/f{i}"))));
        let prior = ReadVersion::new(7, input.clone()).unwrap();
        input[0].summary = b"updated".as_slice().into();
        let mut extra = vec![input[0].clone(), row("/extra")];
        extra.extend((0..SHARD).map(|i| row(&format!("/extra/t{i}"))));
        input.extend_from_slice(&extra[1..]);
        let after = prior.append_flow(8, extra.clone(), input.len()).unwrap();
        let rebuilt = ReadVersion::new(8, input).unwrap();
        assert!(after.iter().eq(rebuilt.iter()));
        assert_eq!(after.changed, extra.len());
        assert_eq!(after.retained, rebuilt.retained);
        assert!(std::ptr::eq(
            prior.at(SHARD).unwrap(),
            after.at(SHARD).unwrap()
        ));
        assert!(prior.get("/extra").is_none());
        assert!(prior.at(0).unwrap().summary.is_empty());
        assert!(prior.append_flow(8, extra, 1).is_err());
        for paths in [
            ["/", "/f0", "/f0/t"],
            ["/", "/new", "/new/g/t"],
            ["/", "/new", "/other"],
            ["/", "/new", "/new"],
            ["/f0", "/new", "/new/t"],
            ["/", "/f0/t", "/f0/t/n"],
        ] {
            assert!(
                prior
                    .append_flow(8, paths.map(row).to_vec(), SHARD + 3)
                    .is_err()
            );
        }
        assert!(prior.get("/new").is_none());
    }

    #[test]
    fn pinned_readers_are_isolated_and_unchanged_rows_shared() {
        let mut rows = vec![row("/")];
        rows.extend((0..SHARD).map(|i| row(&format!("/{i}"))));
        let v = ReadVersion::new(7, rows).unwrap();
        let mut next = row("/0");
        next.status = Status::Active;
        let update = v.update(8, vec![next, row("/1")]).unwrap();
        assert_eq!(update.changed, 1);
        assert_eq!(v.get("/0").unwrap().status, Status::Queued);
        assert_eq!(update.get("/0").unwrap().status, Status::Active);
        assert!(Arc::ptr_eq(&v.shards[1], &update.shards[1]));
        assert!(v.update(8, vec![row("/missing")]).is_err());
        assert!(v.update(6, vec![]).is_err());
    }
}
