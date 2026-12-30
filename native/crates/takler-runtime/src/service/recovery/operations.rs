//! Owner-only decisions are journaled by the same transaction as their
//! effect. A retry returns the receipt, with no new effect or permission.
use super::{
    Service,
    inventory::{STALE, require_owner},
};
use crate::{
    Handle, Moment, Progress,
    request::{Decision, Intervention, Target},
    service::owner,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use takler_core::Error;

// Retiring operation identifiers silently could replay a lost request.
pub(super) const MAX_RECORDS: usize = 16_384;
const INVALID: Error = Error::State("invalid recovery ledger");

#[derive(Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Delivery {
    Recorded,
    Unknown,
    Returned,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Outcome {
    Cancel {
        target: Box<Target>,
        reason_sha256: String,
        delivery: Delivery,
        completed: Option<bool>,
    },
    Resolve {
        target: Box<Target>,
        evidence_sha256: String,
        completed: bool,
    },
    Confirm {
        released: bool,
    },
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    session: String,
    manifest: String,
    request_sha256: String,
    utc_seconds: u64,
    revision: u64,
    outcome: Outcome,
}

impl Receipt {
    fn reply(&self, operation: &str, fresh: bool) -> Value {
        let mut v = json!(self.outcome);
        if let Outcome::Cancel { completed, .. } = &self.outcome {
            v["verified"] = json!(completed.is_some());
        }
        v["operation"] = json!(operation);
        v["fresh"] = json!(fresh);
        v["session"] = json!(self.session);
        v["manifest"] = json!(self.manifest);
        v["revision"] = json!(self.revision);
        v["utc_seconds"] = json!(self.utc_seconds);
        v
    }
}

impl Service {
    // Init can arrive after the request. It can add a site job id, never
    // change the identity of the attempt for which cancellation was requested.
    fn validate_cancellations(&self) -> Result<(), Error> {
        let mut pending = 0;
        for (id, receipt) in &self.recovery.records {
            if let Outcome::Cancel {
                target,
                completed: None,
                ..
            } = &receipt.outcome
            {
                let current = self.target(
                    target.run.clone(),
                    target.attempt,
                    target.attempt_id.clone(),
                )?;
                if self.missing.is_none()
                    || current.path != target.path
                    || target.task_id.is_some() && current.task_id != target.task_id
                    || !self.attempts.cancelled(target.attempt)
                    || self.recovery.cancellation(target.attempt) != Some(id)
                {
                    return Err(INVALID);
                }
                pending += 1;
            }
        }
        if pending != self.recovery.cancelling.len() {
            return Err(INVALID);
        }
        Ok(())
    }

    // Only the local caller that received a fresh, committed intent invokes
    // the adapter. Its return says nothing about the original job's outcome.
    pub(in crate::service) fn recovery_delivered(
        &mut self,
        local: bool,
        operation: &str,
    ) -> Result<Value, Error> {
        require_owner(local)?;
        let session = self.session();
        const NOT_PENDING: Error = Error::State("no matching recovery cancellation");
        let receipt = self
            .recovery
            .records
            .get_mut(operation)
            .ok_or(NOT_PENDING)?;
        if receipt.session != session {
            return Err(NOT_PENDING);
        }
        match &mut receipt.outcome {
            Outcome::Cancel { delivery, .. } if *delivery != Delivery::Recorded => {
                *delivery = Delivery::Returned
            }
            _ => return Err(NOT_PENDING),
        }
        Ok(receipt.reply(operation, false))
    }
}

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::service) struct Ledger {
    pub(super) session: u64,
    pub(super) confirmed: Option<String>,
    records: BTreeMap<String, Receipt>,
    cancelling: BTreeMap<u64, String>,
}

impl Ledger {
    pub(super) fn cancellation(&self, attempt: u64) -> Option<&String> {
        self.cancelling.get(&attempt)
    }

    pub(in crate::service) fn observe_terminal(&mut self, attempt: u64, success: bool) {
        if let Some(id) = self.cancelling.remove(&attempt)
            && let Some(Receipt {
                outcome: Outcome::Cancel { completed, .. },
                ..
            }) = self.records.get_mut(&id)
        {
            *completed = Some(success);
        }
    }

    pub(super) fn len(&self) -> usize {
        self.records.len()
    }

    pub(super) fn next_session(&mut self) -> Result<(), Error> {
        self.session = self
            .session
            .checked_add(1)
            .ok_or(Error::State("recovery sessions exhausted"))?;
        self.confirmed = None;
        Ok(())
    }
}

impl Service {
    pub(in crate::service) fn check_recovery_ledger(&self) -> Result<(), Error> {
        if self.recovery.len() > MAX_RECORDS || self.missing.is_some() && self.recovery.session == 0
        {
            return Err(INVALID);
        }
        self.validate_cancellations()?;
        if let Some(id) = &self.recovery.confirmed {
            let receipt = self.recovery.records.get(id).ok_or(INVALID)?;
            if receipt.session != self.session()
                || receipt.manifest != self.manifest()?
                || !matches!(receipt.outcome, Outcome::Confirm { released: false })
            {
                return Err(INVALID);
            }
            self.can_confirm()?;
        }
        Ok(())
    }

    pub(in crate::service) fn target(
        &self,
        run: Handle,
        attempt: u64,
        attempt_id: String,
    ) -> Result<Target, Error> {
        self.validate(&run)?;
        let grant = self.attempts.unresolved(attempt, &attempt_id)?;
        let path = grant.ticket.path.clone();
        if owner(&path) != run.path {
            return Err(Error::AttemptMismatch);
        }
        let task_id = self.engine.node(&path)?.execution().task_id.clone();
        Ok(Target {
            run,
            path,
            attempt,
            attempt_id,
            task_id,
        })
    }

    fn settle(
        &mut self,
        target: &Target,
        evidence: String,
        outcome: Progress,
    ) -> Result<(), Error> {
        if evidence.trim().is_empty()
            || evidence.len() > 4096
            || !matches!(outcome, Progress::Abort { .. } | Progress::Complete { .. })
        {
            return Err(Error::State("expected evidence and a terminal outcome"));
        }
        if &self.target(
            target.run.clone(),
            target.attempt,
            target.attempt_id.clone(),
        )? != target
        {
            return Err(Error::AttemptMismatch);
        }
        let password = self.attempts.grant(target.attempt)?.password.clone();
        self.progress(target.attempt, &password, outcome)?;
        if self.engine.node(&target.path)?.execution().attempt == Some(target.attempt) {
            self.runs
                .get_mut(&target.run.path)
                .unwrap()
                .reconciled
                .insert(target.path.clone(), (target.attempt_id.clone(), evidence));
        }
        Ok(())
    }

    pub(in crate::service) fn reconcile(
        &mut self,
        target: Target,
        evidence: String,
        outcome: Progress,
        now: Moment,
    ) -> Result<Value, Error> {
        if self.missing.is_none() {
            self.settle(&target, evidence, outcome)?;
            return Ok(Value::Null);
        }
        let change = Intervention {
            operation: format!("~resolve-{}-{}", self.recovery.session, target.attempt),
            manifest: self.manifest()?,
            decision: Decision::Resolve {
                target: Box::new(target),
                evidence,
                outcome,
            },
        };
        self.record(change, now)
    }

    pub(in crate::service) fn recovery_operation(
        &self,
        local: bool,
        id: &str,
    ) -> Result<Value, Error> {
        require_owner(local)?;
        Ok(self
            .recovery
            .records
            .get(id)
            .map_or(Value::Null, |r| r.reply(id, false)))
    }

    pub(in crate::service) fn recovery_apply(
        &mut self,
        local: bool,
        change: Intervention,
        now: Moment,
    ) -> Result<Value, Error> {
        require_owner(local)?;
        let id = &change.operation;
        if id.is_empty()
            || id.len() > 128
            || !id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
        {
            return Err(Error::State("invalid recovery operation id"));
        }
        self.record(change, now)
    }

    fn record(&mut self, change: Intervention, now: Moment) -> Result<Value, Error> {
        let bytes = serde_json::to_vec(&change).map_err(|_| INVALID)?;
        let request_sha256 = format!("{:x}", Sha256::digest(bytes));
        let Intervention {
            operation,
            manifest,
            decision,
        } = change;
        if let Some(old) = self.recovery.records.get(&operation) {
            if old.request_sha256 != request_sha256 {
                return Err(Error::State("conflicting recovery operation"));
            }
            return Ok(old.reply(&operation, false));
        }
        if manifest != self.manifest()? {
            return Err(STALE);
        }
        if self.recovery.len() >= MAX_RECORDS {
            return Err(Error::State("recovery ledger full"));
        }
        let session = self.session();
        let outcome = match decision {
            Decision::Cancel {
                target,
                reason,
                dispatch,
            } => {
                if reason.trim().is_empty() || reason.len() > 4096 {
                    return Err(Error::State("expected a cancellation reason"));
                }
                if self.target(
                    target.run.clone(),
                    target.attempt,
                    target.attempt_id.clone(),
                )? != *target
                {
                    return Err(Error::AttemptMismatch);
                }
                if self.recovery.cancellation(target.attempt).is_some() {
                    return Err(Error::State("cancellation already requested"));
                }
                self.attempts.request_cancel(target.attempt)?;
                self.recovery
                    .cancelling
                    .insert(target.attempt, operation.clone());
                let reason_sha256 = format!("{:x}", Sha256::digest(reason.as_bytes()));
                let delivery = if dispatch {
                    Delivery::Unknown
                } else {
                    Delivery::Recorded
                };
                Outcome::Cancel {
                    target,
                    reason_sha256,
                    delivery,
                    completed: None,
                }
            }
            Decision::Resolve {
                target,
                evidence,
                outcome,
            } => {
                let completed = matches!(outcome, Progress::Complete { .. });
                let evidence_sha256 = format!("{:x}", Sha256::digest(evidence.as_bytes()));
                self.settle(&target, evidence, outcome)?;
                Outcome::Resolve {
                    target,
                    evidence_sha256,
                    completed,
                }
            }
            Decision::Confirm {} => {
                self.can_confirm()?;
                if self.recovery.confirmed.is_some() {
                    return Err(Error::State("recovery already confirmed"));
                }
                self.recovery.confirmed = Some(operation.clone());
                Outcome::Confirm { released: false }
            }
        };
        let receipt = Receipt {
            session,
            manifest,
            request_sha256,
            utc_seconds: now.utc_seconds,
            revision: self.engine.revision(),
            outcome,
        };
        let reply = receipt.reply(&operation, true);
        self.recovery.records.insert(operation, receipt);
        Ok(reply)
    }

    pub(in crate::service) fn finish_recovery(
        &mut self,
        local: bool,
        confirmation: Option<String>,
        now: Moment,
    ) -> Result<Value, Error> {
        require_owner(local)?;
        self.can_confirm()?;
        if confirmation.is_none() && self.recovery.confirmed.is_none() {
            let change = Intervention {
                operation: format!("~confirm-{}", self.recovery.session),
                manifest: self.manifest()?,
                decision: Decision::Confirm {},
            };
            self.record(change, now)?;
        } else if confirmation != self.recovery.confirmed {
            return Err(Error::State("wrong recovery confirmation"));
        }
        self.check_recovery_ledger()?;
        let id = self.recovery.confirmed.take().ok_or(INVALID)?;
        let receipt = self.recovery.records.get_mut(&id).ok_or(INVALID)?;
        receipt.outcome = Outcome::Confirm { released: true };
        // Restart continues to require a separate, deliberate decision.
        self.missing = None;
        if let Some(recent) = &mut self.recent {
            recent.add("/", Some(takler_core::Fields::SERVICE))
        }
        Ok(receipt.reply(&id, false))
    }
}
