//! Read-only delivery of the versioned deduplicated storage format.
pub(crate) mod blurhash;
pub mod catalog;
pub mod http;
pub mod plan;
pub mod reader;
pub mod signed;
pub mod stream;
pub mod tar_frames;
mod whole;
