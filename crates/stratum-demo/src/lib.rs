//! Portable, serialized local HTTP demo adapter.
#![forbid(unsafe_code)]
mod admission;
mod http;
mod service;
pub use http::{Config, serve};
pub use service::Demo;

mod replication;
pub use replication::ReplicationConfig;
