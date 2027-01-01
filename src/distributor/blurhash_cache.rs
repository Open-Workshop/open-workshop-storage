use serde_json::Value;
use sha2::{Digest, Sha256};

pub fn build_blurhash_cache_key(
    real_path: &str,
    mtime_ns: u128,
    size: u64,
    components_x: u32,
    components_y: u32,
    max_dimension: u32,
) -> String {
    let payload = serde_json::json!({
        "path": real_path,
        "mtime_ns": mtime_ns,
        "size": size,
        "components_x": components_x,
        "components_y": components_y,
        "max_dimension": max_dimension,
    });
    let raw = serde_json::to_string(&payload).unwrap_or_default();
    let digest = Sha256::digest(raw.as_bytes());
    use std::fmt::Write as _;
    let mut result = String::with_capacity(digest.len() * 2);
    for byte in digest {
        write!(&mut result, "{byte:02x}").expect("writing to a string cannot fail");
    }
    result
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct CoverMetadata {
    pub blurhash: String,
    pub width: u32,
    pub height: u32,
    pub animated: bool,
}

impl CoverMetadata {
    pub fn to_cache(&self) -> Value {
        serde_json::json!({
            "blurhash": self.blurhash,
            "width": self.width,
            "height": self.height,
            "animated": self.animated,
        })
    }

    pub fn from_cache(data: Value) -> Option<Self> {
        // Old entries lack the animation flag. Recompute on demand using the same key.
        let result: Self = serde_json::from_value(data).ok()?;
        (!result.blurhash.is_empty() && result.width > 0 && result.height > 0).then_some(result)
    }
}
