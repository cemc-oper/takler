//! Stream the public projection, keeping only the current node and the
//! last transmitted chunk. No export request performs disk IO on the owner.
use super::{CHUNK_SIZE, Snapshot};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::{Arc, Mutex};
use takler_core::Error;

pub struct Export {
    view: Arc<Snapshot>,
    cursor: Mutex<Cursor>,
}

struct Cursor {
    row: usize,
    line: String,
    offset: usize,
    bytes: usize,
    digest: Sha256,
    last: Option<(usize, Value)>,
    finished: bool,
    failed: bool,
}

impl Export {
    pub const MAX_BYTES: usize = 1024 * 1024 * 1024;
    pub fn new(view: Arc<Snapshot>) -> Self {
        let header = json!({"kind":"takler.public","schema_version":1,"stamp":view.stamp(),"service":view.service_state()});
        let cursor = Cursor {
            row: 0,
            line: format!("{header}\n"),
            offset: 0,
            bytes: 0,
            digest: Sha256::new(),
            last: None,
            finished: false,
            failed: false,
        };
        Self {
            view,
            cursor: Mutex::new(cursor),
        }
    }

    pub(crate) fn stamp(&self) -> Value {
        self.view.stamp()
    }

    pub fn epoch(&self) -> u64 {
        self.view.epoch()
    }

    /// An interrupted reply may be requested again at the same byte offset.
    /// No client can skip a block, seek backwards or move a peer's export.
    pub fn chunk(&self, start: usize) -> Result<Value, Error> {
        let mut current = self
            .cursor
            .try_lock()
            .map_err(|_| Error::State("export in use"))?;
        if current.failed {
            return Err(Error::State("export failed"));
        }
        if let Some((previous, answer)) = &current.last
            && start == *previous
        {
            return Ok(answer.clone());
        }
        if current.finished || start != current.bytes {
            return Err(Error::State("unexpected export offset"));
        }
        current.failed = true;
        let data = current.take(&self.view, CHUNK_SIZE, Self::MAX_BYTES)?;
        current.last = Some((start, data.clone()));
        current.failed = false;
        Ok(data)
    }
}

impl Cursor {
    fn take(&mut self, view: &Snapshot, limit: usize, maximum: usize) -> Result<Value, Error> {
        let mut data = String::with_capacity(limit);
        while data.len() < limit {
            if self.offset == self.line.len() {
                let Some(node) = view.node(self.row) else {
                    break;
                };
                self.line = view.encode(node)?;
                self.line.push('\n');
                self.row += 1;
                self.offset = 0;
            }
            let end = (self.offset + limit - data.len()).min(self.line.len());
            let end = self.line.floor_char_boundary(end);
            if end == self.offset {
                break;
            }
            data.push_str(&self.line[self.offset..end]);
            self.offset = end;
        }
        let start = self.bytes;
        self.bytes += data.len();
        if self.bytes > maximum || data.is_empty() {
            return Err(Error::State("invalid public export size"));
        }
        self.digest.update(data.as_bytes());
        self.finished = self.offset == self.line.len() && view.node(self.row).is_none();
        let mut part = json!({"stamp":view.stamp(),"start":start,"data":data,"next":(!self.finished).then_some(self.bytes)});
        if self.finished {
            part["total_bytes"] = json!(self.bytes);
            part["rows"] = json!(self.row);
            part["sha256"] = json!(format!("{:x}", self.digest.clone().finalize()));
            self.line = String::new();
        }
        Ok(part)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Service;

    #[test]
    fn empty_exports_have_a_verifiable_header_and_no_positive_node_count() {
        let mut service = Service::new(0, 0).unwrap();
        let view = Arc::new(service.snapshot(None).unwrap());
        let stream = Export::new(view.clone());
        assert!(stream.chunk(1).is_err());
        let part = stream.chunk(0).unwrap();
        let bytes = part["data"].as_str().unwrap().as_bytes();
        assert_eq!(part["rows"], 0);
        assert_eq!(part["total_bytes"], bytes.len());
        assert!(part["next"].is_null());
        assert_eq!(part["sha256"], format!("{:x}", Sha256::digest(bytes)));
        assert_eq!(stream.chunk(0).unwrap(), part);
        assert!(stream.chunk(bytes.len()).is_err());
        let too_small = Export::new(view.clone());
        let mut cursor = too_small.cursor.lock().unwrap();
        assert!(cursor.take(&view, 16, 15).is_err());
    }
}
