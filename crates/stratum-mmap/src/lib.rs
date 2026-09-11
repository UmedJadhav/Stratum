//! Read-only immutable table mappings with checked range and owner lifetime bounds.
#![deny(unsafe_code)]

#[allow(unsafe_code)]
mod mapping;

pub use mapping::{Mapping, MappingWork, mapping_work};
#[allow(unsafe_code)]
mod table;
pub use table::MappedTable;
