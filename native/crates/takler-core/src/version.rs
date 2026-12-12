//! Immutable preorder index for service readers. Private execution data never
//! enters the public record type. Structural changes rebuild the index.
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
        let mut index = HashMap::with_capacity(rows.len());
        let mut shards: Vec<Arc<Vec<Arc<PublicRecord>>>> = Vec::new();
        let mut retained = 0;
        for (i, row) in rows.into_iter().enumerate() {
            if i > 0 {
                let parent = row.path.rsplit_once('/').ok_or("invalid path")?.0;
                if !index.contains_key(if parent.is_empty() { "/" } else { parent }) {
                    return Err("missing parent");
                }
            }
            if index.insert(row.path.clone(), i).is_some() {
                return Err("duplicate path");
            }
            retained += row.bytes();
            if i % SHARD == 0 {
                shards.push(Arc::new(Vec::new()));
            }
            Arc::make_mut(&mut shards[i / SHARD]).push(Arc::new(row));
        }
        Ok(Self {
            revision,
            changed: index.len(),
            index: Arc::new(index),
            shards,
            retained,
        })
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
