//! Only one background encoder can pin a private generation. The owner
//! remains the only writer of the active log and committed marker.
use super::Driver;
use crate::{Moment, journal::Prepared};
use serde_json::{Value, json};
use std::{
    thread::{Builder, JoinHandle},
    time::Instant,
};
use takler_core::Error;

pub(super) struct Saving {
    generation: u64,
    through: u64,
    original_tail: (u64, u64),
    started: Instant,
    work: JoinHandle<Result<Prepared, Error>>,
}

impl Saving {
    pub(super) fn status(&self) -> Value {
        json!({"generation":self.generation,"through":self.through,
            "elapsed_ms":self.started.elapsed().as_millis() as u64})
    }

    pub(super) fn discard(self) {
        let _ = self.work.join();
    }
}

impl Driver {
    pub(super) fn start_checkpoint(&mut self, now: Moment) -> Result<Value, Error> {
        let log = self
            .history
            .as_ref()
            .ok_or(Error::State("checkpoint requires a durable owner"))?;
        if let Some(saving) = &self.saving {
            return Ok(saving.status());
        }
        let started = Instant::now();
        self.failed = true;
        let cut = self.service.checkpoint(now)?;
        let plan = log.plan(cut.slots())?;
        let (generation, through) = plan.id();
        let work = Builder::new()
            .name("takler-checkpoint".into())
            .spawn(move || plan.write(cut))
            .map_err(|_| Error::State("cannot start checkpoint writer"))?;
        let saving = Saving {
            generation,
            through,
            original_tail: log.tail(),
            started,
            work,
        };
        let answer = saving.status();
        self.saving = Some(saving);
        self.timing.checkpoint_pin.add(started);
        self.failed = false;
        Ok(answer)
    }

    pub(super) fn finish_checkpoint(&mut self, wait: bool) -> Result<(), Error> {
        let Some(state) = &self.saving else {
            return Ok(());
        };
        // Rein in a slow encoder before the suffix can grow by another
        // unbounded burst. One already-admitted frame can cross either cap.
        if !wait && !state.work.is_finished() {
            let (bytes, records) = self.history.as_ref().expect("durable owner").tail();
            if bytes - state.original_tail.0 < 8 * 1024 * 1024
                && records - state.original_tail.1 < 8192
            {
                return Ok(());
            }
        }
        self.failed = true;
        let saving = self.saving.take().expect("pending checkpoint");
        let prepared = saving
            .work
            .join()
            .map_err(|_| Error::State("checkpoint writer failed"))??;
        let started = Instant::now();
        self.history
            .as_mut()
            .expect("durable owner")
            .publish(prepared)?;
        self.timing.checkpoint_publish.add(started);
        self.timing.checkpoint_total.add(saving.started);
        self.failed = false;
        Ok(())
    }
}
