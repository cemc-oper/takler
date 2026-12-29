//! Experimental in-process service driver. The core never performs host I/O.
#![forbid(unsafe_code)]

mod attempts;
pub use attempts::{Attempts, Channel, CommandExit, CommandReceipt, Grant, Notice, Stage};

mod catalog;
pub use catalog::{Catalog, Compiled, Document, Implementation, MAX_PAYLOAD};

mod rotation;
pub use rotation::{Dispatch, Rotation, SliceStats};

mod request;
pub use request::{Handle, Progress, Request};
mod service;
pub use service::{Moment, Service, Work};

mod driver;
#[cfg(test)]
mod journal;
pub use driver::{Endpoint, Response, Runtime};

mod listener;
pub use listener::Listener;

mod shell;
pub use shell::{ShellPool, ShellTemplate};
