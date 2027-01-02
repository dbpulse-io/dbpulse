//! Command-line parsing, validation, and monitor startup.

pub mod actions;
pub mod commands;
pub mod dispatch;
mod remote;
pub mod start;

pub use start::{start, start_with_shutdown};
