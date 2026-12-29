//! Experimental in-process service driver. The core never performs host I/O.
#![forbid(unsafe_code)]

mod rotation;
pub use rotation::{Dispatch, Rotation, SliceStats};
