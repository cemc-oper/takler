//! A watch owns at most one unacknowledged immutable batch. Further changes
//! collect independently and cannot alter the batch being transmitted.
use super::{Answer, Response};
use crate::{
    Handle, Service, Snapshot,
    attempts::secret,
    request::WatchRead,
    service::changes::{Delta, MAX_PATHS},
};
use serde_json::{Value, json};
use std::{
    fs::File,
    sync::{Arc, Weak},
    time::{Duration, Instant},
};
use subtle::ConstantTimeEq;
use takler_core::{Error, JobPassword};

const READERS: usize = 4;
const PINNED: usize = 8;
const MAX_TTL: u64 = 3_600_000;
const BATCH_TTL: Duration = Duration::from_secs(60);
const CONFLICT: Error = Error::State("watch position conflict");
const FULL: Error = Error::State("watch capacity reached");

fn fresh() -> Result<String, Error> {
    secret(&mut File::open("/dev/urandom").map_err(|_| Error::State("no OS entropy"))?)
}

pub(super) struct Batch {
    pub(super) view: Arc<Snapshot>,
    id: String,
    through: u64,
    start: Instant,
    changes: Option<Delta>,
}

impl Batch {
    fn header(&self, after: &Option<String>) -> Value {
        json!({"state":"batch","after":after,"batch":self.id,"stamp":self.view.stamp(),
             "initial":self.changes.is_none(),"changed":self.changes.as_ref().map(Delta::len),
             "service":self.view.service_state(),
             "service_changed":self.changes.as_ref().is_none_or(|d|d.service)})
    }

    pub(super) fn page(&self, start: usize, limit: usize) -> Result<Value, Error> {
        let mut page = if let Some(changes) = &self.changes {
            changes.page(&self.view, start, limit)?
        } else {
            self.view.page(start, limit)?
        };
        page["batch"] = json!(self.id);
        Ok(page)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_observation_without_a_business_edit_is_delivered_once() {
        use crate::Moment;
        let mut service = Service::new(0, 0).unwrap();
        let mut cmd = |msg: Value| {
            service
                .command(
                    serde_json::from_value(msg).unwrap(),
                    true,
                    Moment::default(),
                )
                .unwrap()
        };
        let definition = cmd(json!({"op":"load","document":{
            "flow":{"type_id":"takler.flow","name":"m","children":[{"type_id":"takler.task","name":"gate",
            "events":[{"name":"go"}],"trigger":"./gate:go == set"}]},
            "actions":[["/m/gate",{"kind":"inline"}]]
        }}));
        let run = cmd(json!({"op":"begin","definition":definition}));
        let mut watches = Watches::default();
        let token = watches
            .open(
                &mut service,
                Some(serde_json::from_value(run).unwrap()),
                60_000,
                vec![],
                10,
            )
            .unwrap();
        let key = token["token"].as_str().unwrap();
        let baseline = watches.readers[0].pending.clone().unwrap();
        let after = Some(baseline.id.clone());
        watches
            .read(
                &mut service,
                key,
                WatchRead::Ack {
                    batch: baseline.id.clone(),
                },
            )
            .unwrap();
        assert!(service.advance(Moment::default()).unwrap().is_empty());
        let Answer::Data(reply) = watches
            .read(&mut service, key, WatchRead::Poll { after })
            .unwrap()
        else {
            panic!()
        };
        let old = baseline.view.stamp();
        let new = &reply.value["stamp"];
        assert_eq!(new["revision"], old["revision"]);
        assert_ne!(new["epoch"], old["epoch"]);
        assert_ne!(new["observation"], old["observation"]);
        let current = watches.readers[0].pending.clone().unwrap();
        let page = current.page(0, 16).unwrap();
        assert_eq!(page["rows"][0]["path"], "/m/gate");
        assert_eq!(page["hints"][0], json!({"fields":[],"observation":true}));
        let after = Some(current.id.clone());
        watches
            .read(
                &mut service,
                key,
                WatchRead::Ack {
                    batch: current.id.clone(),
                },
            )
            .unwrap();
        let Answer::Data(reply) = watches
            .read(&mut service, key, WatchRead::Poll { after })
            .unwrap()
        else {
            panic!()
        };
        assert_eq!(reply.value["state"], "unchanged");
    }

    #[test]
    fn completed_flow_publishes_one_runtime_change_at_a_minute_boundary() {
        use crate::Moment;
        let mut s = Service::new(0, 0).unwrap();
        let mut command = |q: Value| {
            s.command(serde_json::from_value(q).unwrap(), true, Moment::default())
                .unwrap()
        };
        let definition = command(json!({"op":"load","document":{
            "flow":{"type_id":"takler.flow","name":"clock","children":[{"type_id":"takler.task","name":"t"}]},
            "actions":[["/clock/t",{"kind":"inline"}]]
        }}));
        let handle = command(json!({"op":"begin","definition":definition}));
        while s.pending() {
            assert!(s.advance(Moment::default()).unwrap().is_empty());
        }
        let mut watches = Watches::default();
        let lease = watches
            .open(
                &mut s,
                Some(serde_json::from_value(handle).unwrap()),
                60_000,
                vec![],
                10,
            )
            .unwrap();
        let key = lease["token"].as_str().unwrap();
        let original = watches.readers[0].pending.clone().unwrap();
        assert_eq!(original.page(0, 1).unwrap()["rows"][0]["state"], "complete");
        let id = original.id.clone();
        watches
            .read(&mut s, key, WatchRead::Ack { batch: id.clone() })
            .unwrap();
        let mut tick = |second: u64| {
            s.tick(Moment {
                utc_seconds: second,
                elapsed_ms: second * 1000,
            })
            .unwrap()
        };
        tick(60);
        tick(61);
        watches
            .read(&mut s, key, WatchRead::Poll { after: Some(id) })
            .unwrap();
        let delta = watches.readers[0].pending.clone().unwrap();
        let page = delta.page(0, 10).unwrap();
        assert_eq!(page["rows"], original.page(0, 1).unwrap()["rows"]);
        assert_eq!(
            page["hints"],
            json!([{"fields":["runtime"],"observation":false}])
        );
        assert_eq!(
            page["stamp"]["observation"],
            original.view.stamp()["observation"]
        );
        assert_eq!(
            page["stamp"]["revision"].as_u64(),
            Some(original.view.stamp()["revision"].as_u64().unwrap() + 1)
        );
        let batch = delta.id.clone();
        watches
            .read(
                &mut s,
                key,
                WatchRead::Ack {
                    batch: batch.clone(),
                },
            )
            .unwrap();
        let Answer::Data(reply) = watches
            .read(&mut s, key, WatchRead::Poll { after: Some(batch) })
            .unwrap()
        else {
            panic!()
        };
        assert_eq!(reply.value["state"], "unchanged");
    }

    #[test]
    fn retired_batches_release_roots_even_when_the_reader_never_returns() {
        let mut service = Service::new(0, 0).unwrap();
        let mut subscriptions = Watches::default();
        let token = subscriptions
            .open(&mut service, None, MAX_TTL, vec![], 32)
            .unwrap()["token"]
            .as_str()
            .unwrap()
            .to_owned();
        let held = subscriptions
            .read(
                &mut service,
                &token,
                WatchRead::Page {
                    batch: subscriptions.readers[0]
                        .pending
                        .as_ref()
                        .unwrap()
                        .id
                        .clone(),
                    start: 0,
                    limit: 2,
                },
            )
            .unwrap();
        subscriptions.expire(&mut service, Instant::now() + BATCH_TTL);
        assert!(service.recent.is_none());
        assert_eq!(subscriptions.readers[0].reset, Some("batch_expired"));
        assert_eq!(subscriptions.pinned.len(), 1);
        drop(held);
        assert_eq!(subscriptions.status(&mut service)["pinned"], 0);
        subscriptions.expire(&mut service, Instant::now() + Duration::from_secs(3601));
        assert!(subscriptions.readers.is_empty());
        assert!(
            subscriptions
                .read(&mut service, &token, WatchRead::Poll { after: None })
                .is_err()
        );
    }
}

struct Reader {
    key: JobPassword,
    scope: Option<Handle>,
    parameters: Vec<String>,
    max_paths: usize,
    expires: Instant,
    position: u64,
    after: Option<String>,
    pending: Option<Arc<Batch>>,
    reset: Option<&'static str>,
}

impl Reader {
    fn accepts(&self, key: &str) -> bool {
        bool::from(self.key.expose().as_bytes().ct_eq(key.as_bytes()))
    }

    fn require(&self, id: &str) -> Result<&Arc<Batch>, Error> {
        self.pending.as_ref().filter(|b| b.id == id).ok_or(CONFLICT)
    }

    fn batch(
        &mut self,
        service: &mut Service,
        pinned: &mut Vec<Weak<Snapshot>>,
        changes: Option<Delta>,
    ) -> Result<(), Error> {
        if pinned.len() >= PINNED {
            return Err(FULL);
        }
        let id = fresh()?;
        let view =
            Arc::new(service.selected_snapshot(self.scope.clone(), self.parameters.clone())?);
        let through = service
            .recent
            .get_or_insert_with(Default::default)
            .position();
        pinned.push(Arc::downgrade(&view));
        self.pending = Some(Arc::new(Batch {
            view,
            id,
            through,
            start: Instant::now(),
            changes,
        }));
        Ok(())
    }

    fn rebuild(&mut self, reason: &'static str) -> Value {
        self.pending = None;
        self.reset = Some(reason);
        json!({"state":"rebuild","reason":reason})
    }

    fn poll(
        &mut self,
        service: &mut Service,
        pinned: &mut Vec<Weak<Snapshot>>,
        after: Option<String>,
    ) -> Result<Value, Error> {
        if after != self.after {
            return Err(CONFLICT);
        }
        if let Some(batch) = &self.pending {
            return Ok(batch.header(&after));
        }
        let log = service.recent.as_ref().expect("live watch history");
        let changes = match log.since(self.position, self.scope.as_ref(), self.max_paths) {
            Ok(d) => d,
            Err(reason) => return Ok(self.rebuild(reason)),
        };
        if changes.empty() {
            // No work in this scope was skipped. Moving this private cursor
            // keeps unrelated traffic from filling an active reader's history.
            self.position = log.position();
            return Ok(json!({"state":"unchanged","after":self.after}));
        }
        self.batch(service, pinned, Some(changes))?;
        Ok(self.pending.as_ref().unwrap().header(&after))
    }

    fn ack(&mut self, id: String) -> Result<Value, Error> {
        if self.after.as_ref() != Some(&id) {
            self.position = self.require(&id)?.through;
            self.pending = None;
            self.after = Some(id);
        }
        Ok(json!({"state":"acked","after":self.after}))
    }
}

#[derive(Default)]
pub(super) struct Watches {
    readers: Vec<Reader>,
    // Account for requests already authorized but still encoding a page.
    pinned: Vec<Weak<Snapshot>>,
}

impl Watches {
    pub(super) fn expire(&mut self, service: &mut Service, now: Instant) {
        self.readers.retain(|r| now < r.expires);
        for reader in &mut self.readers {
            if reader
                .pending
                .as_ref()
                .is_some_and(|b| now.saturating_duration_since(b.start) >= BATCH_TTL)
            {
                reader.pending = None;
                reader.reset = Some("batch_expired");
            }
        }
        self.pinned.retain(|p| p.strong_count() != 0);
        if self.readers.iter().all(|r| r.reset.is_some()) {
            service.recent = None;
        }
    }

    pub(super) fn revoke(&mut self, service: &mut Service) {
        self.readers.clear();
        self.expire(service, Instant::now())
    }

    pub(super) fn close(&mut self, service: &mut Service, token: &str) -> bool {
        let before = self.readers.len();
        self.readers.retain(|r| !r.accepts(token));
        let removed = before != self.readers.len();
        self.expire(service, Instant::now());
        removed
    }

    pub(super) fn open(
        &mut self,
        service: &mut Service,
        scope: Option<Handle>,
        ttl_ms: u64,
        parameters: Vec<String>,
        max_paths: usize,
    ) -> Result<Value, Error> {
        if !(1..=MAX_TTL).contains(&ttl_ms) || !(1..=MAX_PATHS).contains(&max_paths) {
            return Err(Error::State("invalid watch limits"));
        }
        self.expire(service, Instant::now());
        if self.readers.len() >= READERS {
            return Err(FULL);
        }
        let key = fresh()?;
        let mut reader = Reader {
            key: JobPassword::new(key.clone()),
            scope,
            parameters,
            max_paths,
            expires: Instant::now() + Duration::from_millis(ttl_ms),
            position: 0,
            after: None,
            pending: None,
            reset: None,
        };
        reader.batch(service, &mut self.pinned, None)?;
        self.readers.push(reader);
        Ok(json!({"token":key,"ttl_ms":ttl_ms}))
    }

    pub(super) fn read(
        &mut self,
        service: &mut Service,
        token: &str,
        request: WatchRead,
    ) -> Result<Answer, Error> {
        let now = Instant::now();
        self.expire(service, now);
        let reader = self
            .readers
            .iter_mut()
            .find(|r| r.accepts(token))
            .ok_or(Error::State("watch unavailable"))?;
        let value = if let Some(reason) = reader.reset {
            reader.rebuild(reason)
        } else if !service.current_scope(reader.scope.as_ref()) {
            reader.rebuild("scope_changed")
        } else {
            match request {
                WatchRead::Poll { after } => reader.poll(service, &mut self.pinned, after)?,
                WatchRead::Ack { batch } => reader.ack(batch)?,
                WatchRead::Page {
                    batch,
                    start,
                    limit,
                } => {
                    return Ok(Answer::WatchPage(
                        reader.require(&batch)?.clone(),
                        start,
                        limit,
                    ));
                }
                WatchRead::Detail {
                    batch,
                    path,
                    start,
                    limit,
                } => {
                    return Ok(Answer::Detail(
                        reader.require(&batch)?.view.clone(),
                        path,
                        start,
                        limit,
                    ));
                }
            }
        };
        Ok(Answer::Data(Response {
            epoch: service.epoch(),
            value,
        }))
    }

    pub(super) fn status(&mut self, service: &mut Service) -> Value {
        self.expire(service, Instant::now());
        let age = self
            .readers
            .iter()
            .filter_map(|r| r.pending.as_ref())
            .map(|p| p.start.elapsed().as_millis())
            .max()
            .unwrap_or(0);
        json!({"active":self.readers.len(),"capacity":READERS,"pinned":self.pinned.len(),
            "max_pinned":PINNED,"max_ttl_ms":MAX_TTL,"batch_ttl_ms":BATCH_TTL.as_millis(),
            "oldest_ms":age,"rebuild":self.readers.iter().filter(|r|r.reset.is_some()).count(),
            "history":service.recent.as_ref().map(|r|r.status())})
    }
}
