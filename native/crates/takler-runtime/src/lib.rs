//! Experimental in-process service driver. The core never performs host I/O.
#![forbid(unsafe_code)]

/// Shared by the Python binding and read-only service discovery.
pub const EMBEDDED_API: u32 = 1;

mod attempts;
pub use attempts::{Attempts, Channel, CommandExit, CommandReceipt, Grant, Notice, Stage};

mod catalog;
pub use catalog::{Catalog, Compiled, Document, Implementation, MAX_PAYLOAD};

mod rotation;
pub use rotation::{Dispatch, Rotation, SliceStats};

mod request;
pub use request::{Handle, Progress, Request};
mod service;
pub use service::{Export, Moment, Service, Snapshot, Work};

mod driver;
mod journal;
pub use driver::{Endpoint, Response, Runtime};
pub use journal::JournalPosition;

mod listener;
pub use listener::Listener;

mod shell;
pub use shell::{ShellPool, ShellTemplate};
