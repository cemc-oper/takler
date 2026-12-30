//! Page an operator's current review, never a copy of the credential table.
//! All fields that can change the decision belong in the manifest. Idle
//! clock polls and the elapsed time of a reader must not invalidate it.
use super::Service;
use crate::service::owner;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use takler_core::Error;

const PAGE: usize = 64;
pub(super) const STALE: Error = Error::State("stale recovery manifest");

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::service) struct Ledger {
    session: u64,
}

impl Ledger {
    pub(super) fn next_session(&mut self) -> Result<(), Error> {
        self.session = self
            .session
            .checked_add(1)
            .ok_or(Error::State("recovery sessions exhausted"))?;
        Ok(())
    }
}

pub(super) fn require_owner(local: bool) -> Result<(), Error> {
    if local {
        Ok(())
    } else {
        Err(Error::State("recovery requires the local owner"))
    }
}

impl Service {
    pub(super) fn session(&self) -> String {
        format!("{}-{}", self.attempts.instance(), self.recovery.session)
    }

    pub(in crate::service) fn recovery_capabilities(&self, local: bool) -> Result<Value, Error> {
        require_owner(local)?;
        Ok(
            json!({"page_size": PAGE, "recovering":self.missing.is_some(),
            "session":self.missing.as_ref().map(|_| self.session())}),
        )
    }

    pub(super) fn manifest(&self) -> Result<String, Error> {
        let missing = self
            .missing
            .as_ref()
            .ok_or(Error::State("no recovery pending"))?;
        let mut hash = Sha256::new();
        let mut add = |v: Value| {
            hash.update(v.to_string().as_bytes());
            hash.update([0]);
        };
        add(json!([self.session(), self.engine.revision(), missing]));
        for (ticket, channel, stage) in self.attempts.active() {
            let path = &ticket.path;
            let grant = self.attempts.grant(ticket.attempt)?;
            add(json!([
                &self.runs[owner(path)].handle,
                path,
                ticket.attempt,
                grant.attempt_id,
                channel,
                stage,
                self.engine.node(path)?.execution()
            ]));
        }
        Ok(format!("{:x}", hash.finalize()))
    }

    pub(in crate::service) fn recovery_inspect(
        &self,
        local: bool,
        start: usize,
        limit: usize,
        expected: Option<String>,
    ) -> Result<Value, Error> {
        require_owner(local)?;
        if !(1..=PAGE).contains(&limit) || start != 0 && expected.is_none() {
            return Err(Error::State("invalid recovery page"));
        }
        let manifest = self.manifest()?;
        if expected.is_some_and(|m| m != manifest) {
            return Err(STALE);
        }
        let missing = self.missing.as_ref().expect("protected manifest");
        let mut items = Vec::with_capacity(limit);
        let mut total = 0usize;
        for (ticket, channel, _) in self.attempts.active() {
            if total >= start && items.len() < limit {
                let path = &ticket.path;
                let grant = self.attempts.grant(ticket.attempt)?;
                let node = self.engine.node(path)?;
                items.push(json!({"kind":"attempt","manifest":manifest,
                    "target":{"run":self.runs[owner(path)].handle,"path":path,
                         "attempt":ticket.attempt,"attempt_id":grant.attempt_id,
                         "task_id":node.execution().task_id},
                    "channel":channel,"state":node.status(),"try_no":node.execution().try_no}));
            }
            total += 1;
        }
        let pending = total;
        for (name, channel) in missing {
            if total >= start && items.len() < limit {
                items.push(json!({"kind":"missing","implementation":name,"channel":channel}));
            }
            total += 1;
        }
        if start > total {
            return Err(Error::State("invalid recovery page"));
        }
        let end = start + items.len();
        Ok(
            json!({"session":self.session(),"manifest":manifest, "pending":pending,
            "missing":missing.len(), "total":total,"items":items,"next":(end<total).then_some(end)}),
        )
    }
}
