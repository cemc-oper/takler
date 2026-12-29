//! Experimental in-process service driver. The core never performs host I/O.
#![forbid(unsafe_code)]

mod attempts;
pub use attempts::{Attempts, Channel, CommandExit, Grant, Notice, Stage};

mod rotation;
pub use rotation::{Dispatch, Rotation, SliceStats};
