//! Single-owner Linux io_uring laboratory.
#![deny(unsafe_code)]
#[cfg(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
#[allow(unsafe_code)]
mod linux;
mod tokens;
mod buffers;
#[cfg(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
pub use linux::*;
pub use tokens::Token;
