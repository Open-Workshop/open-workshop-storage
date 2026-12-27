pub mod archive;
pub mod experimental;

#[cfg(feature = "dedup-storage")]
pub mod commit;
#[cfg(feature = "dedup-storage")]
pub mod queue;
#[cfg(all(feature = "dedup-storage", unix))]
pub mod service;
#[cfg(feature = "dedup-storage")]
pub mod staging;
#[cfg(feature = "dedup-storage")]
pub mod whole;
#[cfg(feature = "dedup-storage")]
pub mod whole_transfer;

#[cfg(all(test, feature = "dedup-storage", unix))]
#[path = "../../../tests/common/zip_fixture.rs"]
pub(crate) mod zip_fixture;
