//! Bounded per-slot-sequence MPMC laboratory. See `Queue` for progress semantics.
#![deny(unsafe_op_in_unsafe_fn)]
mod platform;
mod queue;
pub use queue::{CapacityError, Layout, Queue};
pub mod baseline;
#[cfg(test)]
#[forbid(unsafe_code)]
mod tests;
