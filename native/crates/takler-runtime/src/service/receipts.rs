//! Bounded diagnostics only. Never use these entries to authorize progress,
//! to grant a retry or to infer the success of an external operation.
use crate::Progress;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, VecDeque};
use subtle::ConstantTimeEq;
use takler_core::{Error, JobPassword};

pub(super) const RETAINED: usize = 4096;

#[derive(Clone, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Receipt {
    credential: [u8; 32],
    message: [u8; 32],
}

#[derive(Default)]
pub(super) struct Receipts {
    entries: HashMap<u64, Receipt>,
    order: VecDeque<u64>,
    duplicates: u64,
    conflicts: u64,
}

impl Receipts {
    pub(super) fn checkpoint(&self) -> Vec<(u64, Receipt)> {
        self.order
            .iter()
            .map(|&id| (id, self.entries[&id].clone()))
            .collect()
    }

    pub(super) fn restore(items: Vec<(u64, Receipt)>) -> Result<Self, Error> {
        let mut book = Self::default();
        for (id, receipt) in items {
            if id == 0 || book.order.len() == RETAINED || book.entries.contains_key(&id) {
                return Err(Error::State("invalid terminal history"));
            }
            book.accepted(id, receipt);
        }
        Ok(book)
    }

    pub(super) fn summary(&self) -> Value {
        json!({"retained":self.entries.len(),"limit":RETAINED,
               "duplicates":self.duplicates,"conflicts":self.conflicts})
    }

    pub(super) fn check(
        &mut self,
        id: u64,
        password: &JobPassword,
        message: &Progress,
    ) -> Result<Option<Receipt>, Error> {
        if !matches!(
            message,
            Progress::Complete { .. }
                | Progress::Abort { .. }
                | Progress::InvalidInput { .. }
                | Progress::InvalidResult { .. }
        ) {
            return Ok(None);
        }
        let credential: [u8; 32] = Sha256::digest(password.expose().as_bytes()).into();
        let digest = || -> Result<[u8; 32], Error> {
            let mut hasher = Sha256::new();
            serde_json::to_writer(&mut hasher, message)
                .map_err(|_| Error::State("invalid terminal report"))?;
            Ok(hasher.finalize().into())
        };
        if let Some(previous) = self.entries.get(&id) {
            if bool::from(previous.credential.ct_eq(&credential)) {
                if previous.message == digest()? {
                    self.duplicates += 1;
                } else {
                    self.conflicts += 1;
                }
            }
            // An expired credential cannot learn the original outcome.
            return Err(Error::AttemptMismatch);
        }
        Ok(Some(Receipt {
            credential,
            message: digest()?,
        }))
    }

    pub(super) fn accepted(&mut self, id: u64, receipt: Receipt) {
        if self.order.len() == RETAINED {
            let first = self.order.pop_front().unwrap();
            self.entries.remove(&first);
        }
        self.order.push_back(id);
        self.entries.insert(id, receipt);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn keep_only_the_last_accepted_reports_in_completion_order() {
        let mut book = Receipts::default();
        let key = JobPassword::new("original".into());
        let ok = Progress::Complete {
            result: json!({"count":1}),
        };
        for n in (1..=RETAINED as u64 + 1).rev() {
            let receipt = book.check(n, &key, &ok).unwrap().unwrap();
            book.accepted(n, receipt);
        }
        assert_eq!(book.entries.len(), RETAINED);
        assert!(!book.entries.contains_key(&(RETAINED as u64 + 1)));
        assert!(
            book.check(1, &JobPassword::new("wrong".into()), &ok)
                .is_err()
        );
        assert!(book.check(1, &key, &ok).is_err());
        assert!(
            book.check(
                1,
                &key,
                &Progress::Abort {
                    reason: "different".into()
                }
            )
            .is_err()
        );
        assert_eq!((book.duplicates, book.conflicts), (1, 1));
    }
}
