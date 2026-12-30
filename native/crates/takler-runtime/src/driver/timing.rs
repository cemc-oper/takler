//! Fixed-size wall-clock counters for the single writer. These are not CPU
//! measurements. No task identifiers, command data or samples are retained.

use super::Action;
use crate::Request;
use crate::request::WatchRead;
use serde::Serialize;
use std::time::Instant;

#[derive(Default, Serialize)]
pub(super) struct Span {
    count: u64,
    total_ns: u64,
    max_ns: u64,
}

impl Span {
    pub(super) fn add(&mut self, started: Instant) {
        let ns = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.count = self.count.saturating_add(1);
        self.total_ns = self.total_ns.saturating_add(ns);
        self.max_ns = self.max_ns.max(ns);
    }
}

#[derive(Default, Serialize)]
pub(super) struct Counters {
    pub(super) queued: Span,
    pub(super) commands: Span,
    pub(super) reads: Span,
    pub(super) feedback: Span,
    pub(super) captures: Span,
    pub(super) export_chunks: Span,
    pub(super) watch_polls: Span,
    pub(super) watch_acks: Span,
    pub(super) slices: Span,
    pub(super) journal: Span,
    pub(super) checkpoint_pin: Span,
    pub(super) checkpoint_publish: Span,
    pub(super) checkpoint_total: Span,
}

impl Counters {
    pub(super) fn class(action: &Action) -> fn(&mut Self) -> &mut Span {
        match action {
            Action::Command(
                Request::OpenSnapshot { .. }
                | Request::OpenExport { .. }
                | Request::OpenWatch { .. },
                ..,
            ) => |c| &mut c.captures,
            Action::Command(
                Request::Watch {
                    read: WatchRead::Poll { .. },
                    ..
                },
                ..,
            ) => |c| &mut c.watch_polls,
            Action::Command(
                Request::Watch {
                    read: WatchRead::Ack { .. },
                    ..
                },
                ..,
            ) => |c| &mut c.watch_acks,
            Action::Command(Request::ExportChunk { start: Some(_), .. }, ..) => {
                |c| &mut c.export_chunks
            }
            Action::Command(request, ..) if request.is_read() => |c| &mut c.reads,
            Action::Launch(_) | Action::Exit(..) | Action::Update(..) | Action::Cancelled(_) => {
                |c| &mut c.feedback
            }
            _ => |c| &mut c.commands,
        }
    }
}
