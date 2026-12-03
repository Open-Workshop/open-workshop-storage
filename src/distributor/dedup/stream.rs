//! Bounded, ordered streaming of compressed archive segments from S3.

use std::io;
use std::sync::Arc;

use axum::body::Body;
use futures_util::{stream, StreamExt};
use object_store::{path::Path, ObjectStore, ObjectStoreExt};

use crate::distributor::dedup::plan::{ArchivePlan, Segment};

// A reader can buffer at most two ranges, each capped by the plan's range
// limit, plus the chunk currently handed to the HTTP server.
const PREFETCH_SEGMENTS: usize = 2;

pub fn body(plan: ArchivePlan, store: Arc<dyn ObjectStore>) -> Body {
    body_with_permit(plan, store, None)
}

/// The optional permit and all outstanding reads are dropped with the body.
/// Buffered futures complete in parallel but yield bytes in manifest order.
pub fn body_with_permit(
    plan: ArchivePlan,
    store: Arc<dyn ObjectStore>,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
) -> Body {
    let source = stream::iter(plan.segments)
        .map(move |segment| {
            let store = store.clone();
            async move {
                let bytes = match segment {
                    Segment::Inline(bytes) => bytes,
                    Segment::Range { key, start, length } => {
                        let end = start
                            .checked_add(length)
                            .ok_or_else(|| io::Error::other("S3 range overflow"))?;
                        let bytes = store
                            .get_range(&Path::from(key), start..end)
                            .await
                            .map_err(|error| {
                                io::Error::other(format!("S3 archive range read failed: {error}"))
                            })?;
                        if bytes.len() as u64 != length {
                            return Err(io::Error::new(
                                io::ErrorKind::UnexpectedEof,
                                "S3 returned an incomplete archive range",
                            ));
                        }
                        bytes
                    }
                };
                Ok::<_, io::Error>(bytes)
            }
        })
        .buffered(PREFETCH_SEGMENTS)
        .map(move |result| {
            let _keep_permit = &permit;
            result
        });
    Body::from_stream(source)
}
