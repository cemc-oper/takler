//! Recreate the authority to execute work separately from restored job data.
//! No executor or launch notice from the previous owner is attached here.
use super::{Service, Stage};
use crate::{Catalog, Channel, CommandExit, CommandReceipt, Notice};
use std::collections::BTreeMap;
use takler_core::{Error, Kind};

mod inventory;
pub(super) use inventory::Ledger;

impl Service {
    pub(crate) fn may_park(&self) -> bool {
        !self.engine.service().running()
            && self.attempts.active().all(|(_, _, state)| {
                matches!(state, Stage::Submitted | Stage::Uncertain | Stage::Detached)
            })
    }

    /// Use only on an isolated reconstruction, before starting the driver.
    /// Retire unclaimed notices. A previously delivered grant may have
    /// produced a side effect, even when no terminal message was received.
    pub fn protect_recovery(&mut self) -> Result<(), Error> {
        if self.runs.values().any(|run| !run.local.is_empty()) {
            return Err(Error::State("local tasks cannot be recovered"));
        }
        self.engine.halt(true);
        self.recovery.next_session()?;
        // Even a previously confirmed child failure must not trigger an
        // automatic retry while disconnecting the former owner.
        self.missing = Some(BTreeMap::new());
        self.publish(false, true)?;
        let scope = self.engine.bunch_key();
        let old: Vec<_> = self
            .attempts
            .active()
            .map(|(t, channel, stage)| {
                (
                    Notice {
                        scope,
                        channel,
                        attempt: t.attempt,
                    },
                    stage,
                )
            })
            .collect();
        for (notice, stage) in old {
            match (stage, notice.channel) {
                (Stage::Reserved, _) => {
                    if self.launch(notice)?.is_some() {
                        return Err(Error::State("grant during recovery"));
                    }
                }
                (Stage::ChildFinished | Stage::Running, Channel::Shell) => {
                    self.command_receipt(
                        notice,
                        CommandReceipt {
                            failure: Some("owner disconnected".into()),
                            ..CommandExit::Unknown.into()
                        },
                    )?;
                    if stage == Stage::Running {
                        self.attempts.detached(notice.attempt)?;
                    }
                }
                _ => self.attempts.detached(notice.attempt)?,
            }
        }
        // Register only the implementations still used by the recovered tree.
        // Superseded definitions place no requirements on a new worker.
        let mut missing = BTreeMap::new();
        for node in self.engine.nodes() {
            let spec = node.attributes();
            if spec.type_id == Kind::Shell {
                let name = spec
                    .script_path
                    .as_ref()
                    .ok_or(Error::State("missing shell binding"))?;
                missing.insert(name.clone(), Channel::Shell);
            } else if let Some(ext) = &spec.extension {
                missing.insert(ext.type_id.clone(), Channel::Python);
            }
        }
        self.catalog = Catalog::default();
        self.missing = Some(missing);
        self.publish(false, true)
    }

    pub(super) fn finish_recovery(&mut self, local: bool) -> Result<(), Error> {
        if !local {
            return Err(Error::State("recovery requires the local owner"));
        }
        let missing = self
            .missing
            .as_ref()
            .ok_or(Error::State("no recovery pending"))?;
        if !missing.is_empty() {
            return Err(Error::State("missing task implementation or version"));
        }
        if self.busy() {
            return Err(Error::State("outstanding attempt"));
        }
        self.missing = None;
        // Keep the manual halt. Restart is a separate, explicit operation.
        Ok(())
    }
}
