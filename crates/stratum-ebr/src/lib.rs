//! Independent bounded, mutex-serialized epoch reclamation laboratory.
#![deny(unsafe_op_in_unsafe_fn)]
mod ebr;
mod platform;
pub use ebr::*;
#[cfg(test)]
#[forbid(unsafe_code)]
mod tests;
