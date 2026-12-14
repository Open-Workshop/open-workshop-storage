//! Build a bounded response window from logical manifest entries.

use std::{collections::HashMap, sync::Arc};

use anyhow::{anyhow, ensure, Result};
use bytes::Bytes;

use super::{
    plan::{ArchivePlan, Segment, StoredChunk, VerifiedFrame},
    response_layout::{Cursor, DirectoryIndex, Element, Sequence},
};
use crate::shared::dedup_format::{ArchiveManifest, ChunkId, ChunkRef};

pub enum WindowElement {
    Inline(Bytes),
    Chunk(ChunkRef),
}

pub struct LogicalWindow {
    pub elements: Vec<WindowElement>,
    pub next: Cursor,
}

/// Collect at most the configured number of logical elements and inline
/// bytes. Chunk locations are intentionally absent until this window is read.
#[cfg(test)]
pub fn collect(
    manifest: &ArchiveManifest,
    cursor: Cursor,
    max_elements: usize,
    max_inline_bytes: usize,
) -> Result<LogicalWindow> {
    collect_with_index(
        manifest,
        cursor,
        max_elements,
        max_inline_bytes,
        Arc::new(DirectoryIndex::new(manifest)),
    )
}

pub fn collect_with_index(
    manifest: &ArchiveManifest,
    cursor: Cursor,
    max_elements: usize,
    max_inline_bytes: usize,
    directories: Arc<DirectoryIndex>,
) -> Result<LogicalWindow> {
    ensure!(
        max_elements > 0 && max_inline_bytes > 0,
        "invalid window limits"
    );
    let mut sequence = Sequence::with_index(manifest, cursor, directories);
    let mut elements = Vec::new();
    let mut inline_bytes = 0usize;
    let mut next = cursor;
    while elements.len() < max_elements {
        let before = sequence.cursor();
        let Some(element) = sequence.next_element()? else {
            next = Cursor::Done;
            break;
        };
        let element = match element {
            Element::Inline(bytes) => {
                let size = inline_bytes
                    .checked_add(bytes.len())
                    .ok_or_else(|| anyhow!("inline size overflow"))?;
                if size > max_inline_bytes {
                    ensure!(
                        !elements.is_empty(),
                        "one metadata frame exceeds the window budget"
                    );
                    next = before;
                    break;
                }
                inline_bytes = size;
                WindowElement::Inline(bytes)
            }
            Element::Chunk(chunk) => WindowElement::Chunk(chunk.clone()),
        };
        elements.push(element);
        next = sequence.cursor();
    }
    Ok(LogicalWindow { elements, next })
}

impl LogicalWindow {
    pub fn chunk_refs(&self) -> Vec<ChunkRef> {
        self.elements
            .iter()
            .filter_map(|element| match element {
                WindowElement::Chunk(chunk) => Some(chunk.clone()),
                WindowElement::Inline(_) => None,
            })
            .collect()
    }

    /// Resolve only this window and select the overlap with [start, end).
    /// `at` is the stream offset at the beginning of this logical window.
    pub fn resolve(
        self,
        chunks: &HashMap<ChunkId, StoredChunk>,
        mut at: u64,
        start: u64,
        end: u64,
        max_range_bytes: u64,
    ) -> Result<(ArchivePlan, u64, Cursor)> {
        ensure!(start < end && max_range_bytes > 0, "invalid response range");
        let mut segments = Vec::new();
        let mut output = 0u64;
        for element in self.elements {
            let length = match &element {
                WindowElement::Inline(bytes) => bytes.len() as u64,
                WindowElement::Chunk(chunk) => {
                    let stored = chunks
                        .get(&chunk.id)
                        .ok_or_else(|| anyhow!("missing chunk"))?;
                    ensure!(stored.plain_size == chunk.plain_size, "chunk size mismatch");
                    let length = u64::from(stored.location.stored_size);
                    ensure!(
                        length > 0 && length <= max_range_bytes,
                        "invalid compressed chunk size"
                    );
                    ensure!(
                        !stored.location.pack_key.is_empty()
                            && stored.location.offset.checked_add(length).is_some(),
                        "invalid chunk location"
                    );
                    length
                }
            };
            let after = at
                .checked_add(length)
                .ok_or_else(|| anyhow!("response offset overflow"))?;
            let begin = start.max(at);
            let finish = end.min(after);
            if begin < finish {
                let from = begin - at;
                let to = finish - at;
                let segment = match element {
                    WindowElement::Inline(bytes) => {
                        Segment::Inline(bytes.slice(usize::try_from(from)?..usize::try_from(to)?))
                    }
                    WindowElement::Chunk(chunk) => {
                        let stored = chunks
                            .get(&chunk.id)
                            .ok_or_else(|| anyhow!("missing chunk"))?;
                        Segment::VerifiedRange {
                            key: stored.location.pack_key.clone(),
                            start: stored.location.offset,
                            length,
                            frames: vec![VerifiedFrame {
                                id: chunk.id,
                                plain_size: chunk.plain_size,
                                offset: 0,
                                length: stored.location.stored_size,
                            }],
                            output_start: from,
                            output_end: to,
                        }
                    }
                };
                segments.push(segment);
                output = output
                    .checked_add(to - from)
                    .ok_or_else(|| anyhow!("window size overflow"))?;
            }
            at = after;
        }
        Ok((
            ArchivePlan {
                segments,
                compressed_bytes: output,
                unpacked_bytes: 0,
            },
            at,
            self.next,
        ))
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/distributor/chunk_window.rs"]
mod tests;
