//! Full coverage with a single cursor and a single follow-up bit per flow.

use std::collections::{HashSet, VecDeque};
use takler_core::{Cursor, Engine, Error, NodeKey, Slice, Spec, Ticket};

/// A synchronous part of the writer. The host only records work here. It may
/// publish to workers after the slice is committed. It must never execute the
/// task, call Python or wait for a free slot inside this interface.
pub trait Dispatch {
    fn available(&self, task: &Spec) -> bool;

    /// Settle the ticket or roll back its preparation before returning.
    fn stage(&mut self, engine: &mut Engine, ticket: Ticket) -> Result<(), Error>;
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct SliceStats {
    pub visited: usize,
    pub staged: usize,
    pub deferred: usize,
    pub started_pass: bool,
    pub finished_pass: bool,
}

struct Turn {
    key: NodeKey,
    cursor: Option<Cursor>,
    again: bool,
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SavedTurn {
    flow: String,
    position: Option<takler_core::FlowPosition>,
    again: bool,
}

#[derive(Default)]
pub struct Rotation {
    pending: VecDeque<Turn>,
}

impl Rotation {
    pub(crate) fn checkpoint(&self, engine: &Engine) -> Result<Vec<SavedTurn>, Error> {
        self.pending
            .iter()
            .map(|turn| {
                let flow = engine.lookup(turn.key)?.path();
                Ok(SavedTurn {
                    flow: flow.into(),
                    position: turn
                        .cursor
                        .as_ref()
                        .map(|c| engine.flow_position(flow, c))
                        .transpose()?,
                    again: turn.again,
                })
            })
            .collect()
    }

    pub(crate) fn restore(engine: &Engine, turns: Vec<SavedTurn>) -> Result<Self, Error> {
        let mut pending = VecDeque::new();
        let mut seen = HashSet::new();
        for SavedTurn {
            flow,
            position,
            again,
        } in turns
        {
            let key = engine.key(&flow)?;
            if !engine.service().running()
                || !seen.insert(key)
                || !engine.begun(&flow)?
                || (again && position.is_none())
            {
                return Err(Error::State("invalid checkpoint rotation"));
            }
            let cursor = position.map(|p| engine.resume_flow(&flow, p)).transpose()?;
            pending.push_back(Turn { key, cursor, again });
        }
        Ok(Self { pending })
    }

    pub fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    pub fn len(&self) -> usize {
        self.pending.len()
    }

    pub(crate) fn next_flow(&self) -> Option<NodeKey> {
        self.pending.front().map(|turn| turn.key)
    }

    pub(crate) fn contains(&self, key: NodeKey) -> bool {
        self.pending.iter().any(|t| t.key == key)
    }

    /// Keep the position of a flow already in the queue, including when it
    /// has yielded partway through a pass. Drop detached identities.
    pub fn request(&mut self, engine: &Engine) -> Result<(), Error> {
        let mut queued = HashSet::with_capacity(self.pending.len());
        self.pending.retain_mut(|turn| {
            if engine.lookup(turn.key).is_err() {
                return false;
            }
            turn.again |= turn.cursor.is_some();
            queued.insert(turn.key);
            true
        });
        for flow in engine.flows() {
            let key = engine.key(flow.path())?;
            if engine.begun(flow.path())? && !queued.contains(&key) {
                self.pending.push_back(Turn {
                    key,
                    cursor: None,
                    again: false,
                });
            }
        }
        Ok(())
    }

    /// Advance one flow at most `budget` child positions. The owner drains
    /// commands, publishes observations and consumes wakeups between calls.
    /// A deferred key has no ticket. Capacity returning requests a fresh
    /// pass through the current tree, never a delayed unconditional Run.
    pub fn advance(
        &mut self,
        engine: &mut Engine,
        budget: usize,
        dispatch: &mut impl Dispatch,
    ) -> Result<Option<SliceStats>, Error> {
        if budget == 0 {
            return Err(Error::State("empty budget"));
        }
        let Some(mut turn) = self.pending.pop_front() else {
            return Ok(None);
        };
        let mut stats = SliceStats {
            started_pass: turn.cursor.is_none(),
            ..Default::default()
        };
        let mut cursor = match turn.cursor.take() {
            Some(cursor) => cursor,
            None => engine.flow_cursor(engine.lookup(turn.key)?.path())?,
        };
        while stats.visited < budget {
            let (step, ready) = engine.visit_with_capacity(
                &mut cursor,
                budget - stats.visited,
                |_| false,
                |task| dispatch.available(task),
            )?;
            stats.visited += step.visited;
            match step.action {
                Slice::Done => {
                    stats.finished_pass = true;
                    break;
                }
                Slice::Yield if ready.is_some() => stats.deferred += 1,
                Slice::Yield => break,
                Slice::Submit(ticket) => {
                    dispatch.stage(engine, ticket)?;
                    stats.staged += 1;
                }
            }
        }
        if !stats.finished_pass {
            turn.cursor = Some(cursor);
            self.pending.push_back(turn);
        } else if turn.again {
            turn.again = false;
            self.pending.push_back(turn);
        }
        Ok(Some(stats))
    }
}
