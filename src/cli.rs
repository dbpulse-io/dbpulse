//! Command-line parsing, validation, and monitor startup.

pub mod actions;
pub mod commands;
pub mod dispatch;
pub mod start;

pub use start::{start, start_with_shutdown};
