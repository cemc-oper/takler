//! Same-build, private service checkpoint. This is separate from a public
//! snapshot: no reader can issue, open or deserialize the credential image.
use super::{
    Check, Checks, Metrics, Moment, RESULT_BUDGET, Run, Service,
    history::valid_id,
    owner,
    receipts::{Receipt, Receipts},
};
use crate::{Channel, Implementation, Rotation, attempts::SavedAttempt, rotation::SavedTurn};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use takler_core::{
    Error,
    checkpoint::{PinnedTree, TreeImage},
};

const FORMAT: &str = "takler.embedded.checkpoint/1";
const INVALID: Error = Error::State("invalid embedded service checkpoint");

pub(super) fn reason<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<&'static str, D::Error> {
    let value = String::deserialize(deserializer)?;
    [
        "",
        "dependency",
        "time",
        "checked",
        "completion",
        "completion_wait",
        "limit",
    ]
    .into_iter()
    .find(|v| *v == value)
    .ok_or_else(|| serde::de::Error::custom("invalid scheduling observation"))
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Owner {
    slots: [usize; 2],
    instance: String,
    registrations: Vec<(Implementation, Channel)>,
    attempts: Vec<SavedAttempt>,
    receipts: Vec<(u64, Receipt)>,
    rotation: Vec<SavedTurn>,
    runs: BTreeMap<String, Run>,
    last_minute: Option<u64>,
    metrics: Metrics,
    epoch: u64,
    observation: u64,
    missing: Option<BTreeMap<String, Channel>>,
    recovery: super::recovery::Ledger,
}

pub(crate) struct Cut {
    tree: PinnedTree,
    facts: Checks,
    owner: Owner,
    now: Moment,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Image {
    format: String,
    generation: u64,
    through: u64,
    now: Moment,
    tree: TreeImage,
    facts: BTreeMap<String, Check>,
    owner: Owner,
}

impl Service {
    /// The writer takes one immutable tree and observation reference, plus
    /// ownership data proportional to live runs, results and pending jobs.
    pub(crate) fn checkpoint(&mut self, now: Moment) -> Result<Cut, Error> {
        if self.runs.values().any(|r| !r.local.is_empty()) {
            return Err(INVALID);
        }
        Ok(Cut {
            now,
            tree: self.engine.pin_checkpoint()?,
            facts: self.checks.clone(),
            owner: Owner {
                slots: self.slots,
                instance: self.attempts.instance().to_owned(),
                registrations: self.catalog.stable_registrations(),
                attempts: self.attempts.checkpoint()?,
                receipts: self.receipts.checkpoint(),
                rotation: self.rotation.checkpoint(&self.engine)?,
                runs: self.runs.clone(),
                last_minute: self.last_minute,
                metrics: self.metrics.clone(),
                epoch: self.epoch,
                observation: self.observation,
                missing: self.missing.clone(),
                recovery: self.recovery.clone(),
            },
        })
    }
}

impl Cut {
    pub(crate) fn slots(&self) -> [usize; 2] {
        self.owner.slots
    }

    /// Called off the writer thread. Only immutable or owned data is reachable.
    pub(crate) fn image(self, generation: u64, through: u64) -> Result<Image, Error> {
        Ok(Image {
            format: FORMAT.into(),
            generation,
            through,
            now: self.now,
            tree: self.tree.image()?,
            facts: self
                .facts
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
            owner: self.owner,
        })
    }
}

impl Image {
    /// Internal replay state only. An owner cannot be started until every
    /// later operation has been replayed and protect_recovery has succeeded.
    pub(crate) fn rebuild(
        self,
        slots: [usize; 2],
        generation: u64,
        through: u64,
    ) -> Result<(Service, Moment), Error> {
        let owner_data = self.owner;
        if slots != owner_data.slots {
            return Err(Error::State(
                "recovery requires the original executor sizes",
            ));
        }
        if self.format != FORMAT
            || generation != self.generation
            || through != self.through
            || !valid_id(&owner_data.instance)
            || owner_data.epoch == 0
        {
            return Err(INVALID);
        }
        let mut service = Service::new(slots[0], slots[1])?;
        service.engine = self.tree.restore()?;
        service.attempts.restore_instance(owner_data.instance);
        service
            .attempts
            .restore(&service.engine, owner_data.attempts)?;
        for (key, lane) in owner_data.registrations {
            service.catalog.register(key, lane, false)?;
        }
        service.receipts = Receipts::restore(owner_data.receipts)?;
        service.rotation = Rotation::restore(&service.engine, owner_data.rotation)?;
        service.runs = owner_data.runs;
        if service.runs.len() != service.engine.flows().count() {
            return Err(INVALID);
        }
        for flow in service.engine.flows() {
            let path = flow.path();
            let run = service.runs.get(path).ok_or(INVALID)?;
            let generation = format!("{}-{}", service.attempts.instance(), flow.generation());
            if run.handle.path != path
                || run.handle.generation != generation
                || !run.local.is_empty()
                || (run.handle.run > 0) != service.engine.begun(path)?
                || run.output_bytes > RESULT_BUDGET
                || run.output_bytes
                    != run
                        .outputs
                        .iter()
                        .map(|(p, v)| Run::output_size(p, v))
                        .sum::<usize>()
            {
                return Err(INVALID);
            }
            for key in run
                .outputs
                .keys()
                .chain(run.commands.keys())
                .chain(run.reconciled.keys())
            {
                if owner(key) != path || !service.engine.node(key)?.kind().is_task() {
                    return Err(INVALID);
                }
            }
        }
        service.epoch = owner_data.epoch;
        service.observation = owner_data.observation;
        service.last_minute = owner_data.last_minute;
        service.metrics = owner_data.metrics;
        service.missing = owner_data.missing;
        service.recovery = owner_data.recovery;
        service.check_recovery_ledger()?;
        if service.missing.is_some() && service.engine.service().running() {
            return Err(INVALID);
        }
        for (path, check) in self.facts {
            service.engine.node(&path)?;
            if check.sequence > service.observation
                || check.revision > service.engine.revision()
                || check.elapsed_ms > self.now.elapsed_ms
            {
                return Err(INVALID);
            }
            service.checks.insert(path, check);
        }
        Ok((service, self.now))
    }
}

#[cfg(test)]
mod tests;
