//! Read-only leases belong to one live process. They have a hard deadline,
//! cannot renew themselves and never enter the recovery journal.

use crate::{Export, Handle, Service, Snapshot, attempts::secret};
use serde_json::{Value, json};
use std::{
    fs::File,
    sync::{Arc, Weak},
    time::{Duration, Instant},
};
use subtle::ConstantTimeEq;
use takler_core::{Error, JobPassword};

const CAPACITY: usize = 4;
const MAX_TTL: u64 = 60_000;
const INVALID: Error = Error::State("snapshot is unavailable");

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Kind {
    Snapshot,
    Export,
}

struct Lease {
    opened: Instant,
    export: Option<Arc<Export>>,
    token: JobPassword,
    expires: Instant,
    view: Arc<Snapshot>,
}

impl Lease {
    fn accepts(&self, given: &str, kind: Kind) -> bool {
        if self.export.is_some() != (kind == Kind::Export) {
            return false;
        }
        bool::from(self.token.expose().as_bytes().ct_eq(given.as_bytes()))
    }
}

#[derive(Default)]
pub(super) struct Views {
    live: Vec<Lease>,
    // An authorized page may still be encoding after explicit release.
    // Count that root against the limit until the caller drops its copy.
    outstanding: Vec<Weak<Snapshot>>,
}

impl Views {
    pub(super) fn revoke(&mut self) {
        self.live.clear();
        self.expire(Instant::now());
    }

    pub(super) fn expire(&mut self, now: Instant) {
        self.live.retain(|e| e.expires > now);
        self.outstanding.retain(|p| p.strong_count() != 0);
    }

    pub(super) fn status(&mut self) -> Value {
        self.expire(Instant::now());
        let cached_bytes = self
            .outstanding
            .iter()
            .filter_map(Weak::upgrade)
            .map(|s| s.cached_bytes())
            .sum::<usize>();
        let oldest = self
            .live
            .iter()
            .map(|v| v.opened.elapsed().as_millis())
            .max()
            .unwrap_or(0);
        json!({"exports":self.live.iter().filter(|v|v.export.is_some()).count(),"oldest_ms":oldest,"capacity":CAPACITY,"active":self.live.len(),"pinned":self.outstanding.len(),"max_ttl_ms":MAX_TTL,
            "detail_bytes":cached_bytes})
    }

    pub(super) fn open(
        &mut self,
        service: &mut Service,
        scope: Option<Handle>,
        ttl_ms: u64,
        parameters: Vec<String>,
        kind: Kind,
    ) -> Result<Value, Error> {
        if !(1..=MAX_TTL).contains(&ttl_ms) {
            return Err(Error::State("invalid snapshot lifetime"));
        }
        self.expire(Instant::now());
        if self.outstanding.len() >= CAPACITY {
            return Err(Error::State("snapshot capacity reached"));
        }
        let token =
            secret(&mut File::open("/dev/urandom").map_err(|_| Error::State("no OS entropy"))?)?;
        let view = Arc::new(service.selected_snapshot(scope, parameters)?);
        let reply = json!({"token":token,"stamp":view.stamp(),"ttl_ms":ttl_ms});
        self.outstanding.push(Arc::downgrade(&view));
        let opened = Instant::now();
        self.live.push(Lease {
            opened,
            export: (kind == Kind::Export).then(|| Arc::new(Export::new(view.clone()))),
            token: JobPassword::new(token),
            expires: opened + Duration::from_millis(ttl_ms),
            view,
        });
        Ok(reply)
    }

    pub(super) fn page(&mut self, token: &str) -> Result<Arc<Snapshot>, Error> {
        self.expire(Instant::now());
        self.live
            .iter()
            .find(|v| v.accepts(token, Kind::Snapshot))
            .map(|e| e.view.clone())
            .ok_or(INVALID)
    }

    pub(super) fn export(&mut self, token: &str) -> Result<Arc<Export>, Error> {
        self.expire(Instant::now());
        self.live
            .iter()
            .find(|v| v.accepts(token, Kind::Export))
            .and_then(|v| v.export.clone())
            .ok_or(Error::State("export is unavailable"))
    }

    pub(super) fn release(&mut self, token: &str, kind: Kind) -> bool {
        self.expire(Instant::now());
        let before = self.live.len();
        self.live.retain(|v| !v.accepts(token, kind));
        self.live.len() < before
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bound_old_roots_even_after_expiry_and_release_during_encoding() {
        let mut s = Service::new(1, 0).unwrap();
        let mut views = Views::default();
        let mut held = Vec::new();
        for _ in 0..CAPACITY {
            let reply = views
                .open(&mut s, None, MAX_TTL, vec![], Kind::Snapshot)
                .unwrap();
            let token = reply["token"].as_str().unwrap();
            held.push(views.page(token).unwrap());
            assert!(views.release(token, Kind::Snapshot));
            assert!(!views.release(token, Kind::Snapshot));
            assert!(views.page(token).is_err());
        }
        assert!(
            views
                .open(&mut s, None, MAX_TTL, vec![], Kind::Snapshot)
                .is_err()
        );
        assert_eq!(views.status()["active"], 0);
        assert_eq!(views.status()["pinned"], CAPACITY);
        held.clear();
        let reply = views
            .open(&mut s, None, MAX_TTL, vec![], Kind::Snapshot)
            .unwrap();
        let token = reply["token"].as_str().unwrap();
        views.expire(Instant::now() + Duration::from_secs(61));
        assert!(views.page(token).is_err());
        assert_eq!(views.status()["pinned"], 0);
        for ttl in [0, MAX_TTL + 1] {
            assert!(
                views
                    .open(&mut s, None, ttl, vec![], Kind::Snapshot)
                    .is_err()
            );
        }
    }
}
