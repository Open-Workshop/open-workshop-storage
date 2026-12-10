//! Best-effort events from requests to the bounded hot-cache worker queue.
use crate::distributor::dedup::hot_pack::SourceRange;

#[derive(Clone, Debug)]
pub enum Event {
    /// A client requested this authoritative range.
    Observe(SourceRange),
    /// A verified hot pack supplied response bytes.
    Hit(uuid::Uuid),
    /// The object was missing or its bytes failed integrity verification.
    Invalid(uuid::Uuid),
}
