//! Experimental in-process service driver. The core never performs host I/O.
#![forbid(unsafe_code)]

mod attempts;
pub use attempts::{Attempts, Channel, CommandExit, Grant, Notice, Stage};

mod catalog;
pub use catalog::{Catalog, Compiled, Document, Implementation, MAX_PAYLOAD};

mod rotation;
pub use rotation::{Dispatch, Rotation, SliceStats};
