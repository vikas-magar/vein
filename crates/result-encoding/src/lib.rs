//! Client-neutral encoders for reference-backed query results.
//!
//! The engine produces [`exec::pipeline::DataChunkView`] values. This crate
//! formats them at client boundaries without adding format dependencies to
//! execution or transport dependencies to the engine.

pub mod arrow_ipc;
pub mod json_lines;
