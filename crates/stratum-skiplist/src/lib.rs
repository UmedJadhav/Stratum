//! Insert-only versioned skiplist laboratory.
#![deny(unsafe_op_in_unsafe_fn)]
mod platform;
pub mod single;
mod skiplist;
pub use skiplist::{
    Error, Frozen, Iter, Limits, Record, SkipList, Statistics, deterministic_height,
};
#[cfg(test)]
mod tests;
