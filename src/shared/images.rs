use std::io::Cursor;
use std::path::Path;

use blurhash::encode;
use image::codecs::webp::WebPEncoder;
use image::{ColorType, DynamicImage, GenericImageView, ImageError};

pub fn image_bytes_to_webp(data: &[u8], _quality: u8) -> Result<Vec<u8>, ImageError> {
    let img = image::load_from_memory(data)?;
    let rgba = img.to_rgba8();
    let mut out = Vec::new();
    let encoder = WebPEncoder::new_lossless(&mut out);
    encoder.encode(
        rgba.as_raw(),
        rgba.width(),
        rgba.height(),
        ColorType::Rgba8.into(),
    )?;
    Ok(out)
}

/// Convert an untrusted upload without allocating an unbounded decoded image.
/// The legacy upload path is intentionally unchanged; the new Loader uses
/// this bounded variant before publishing an image to object storage.
pub fn image_bytes_to_webp_bounded(
    data: &[u8],
    max_pixels: u64,
    max_output_bytes: usize,
) -> Result<Vec<u8>, ImageError> {
    let (width, height) = image::ImageReader::new(Cursor::new(data))
        .with_guessed_format()?
        .into_dimensions()?;
    if width == 0
        || height == 0
        || width > 16384
        || height > 16384
        || u64::from(width) * u64::from(height) > max_pixels
    {
        return Err(ImageError::Limits(image::error::LimitError::from_kind(
            image::error::LimitErrorKind::DimensionError,
        )));
    }
    let mut reader = image::ImageReader::new(Cursor::new(data)).with_guessed_format()?;
    let mut limits = image::Limits::default();
    limits.max_image_width = Some(16384);
    limits.max_image_height = Some(16384);
    limits.max_alloc = Some(64 * 1024 * 1024);
    reader.limits(limits);
    let decoded = reader.decode()?;
    if decoded.dimensions() != (width, height) {
        return Err(ImageError::Limits(image::error::LimitError::from_kind(
            image::error::LimitErrorKind::DimensionError,
        )));
    }
    let rgba = decoded.to_rgba8();
    let mut out = LimitedImageOutput {
        bytes: Vec::new(),
        limit: max_output_bytes,
    };
    WebPEncoder::new_lossless(&mut out).encode(
        rgba.as_raw(),
        rgba.width(),
        rgba.height(),
        ColorType::Rgba8.into(),
    )?;
    Ok(out.bytes)
}

struct LimitedImageOutput {
    bytes: Vec<u8>,
    limit: usize,
}

impl std::io::Write for LimitedImageOutput {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if buf.len() > self.limit.saturating_sub(self.bytes.len()) {
            return Err(std::io::Error::other("encoded image exceeds output limit"));
        }
        self.bytes.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

pub fn image_file_to_webp(
    src_path: impl AsRef<Path>,
    dst_path: impl AsRef<Path>,
    quality: u8,
) -> Result<(), ImageError> {
    let data = std::fs::read(src_path)?;
    let converted = image_bytes_to_webp(&data, quality)?;
    std::fs::write(dst_path, converted)?;
    Ok(())
}

pub fn image_bytes_to_blurhash(
    data: &[u8],
    components_x: u32,
    components_y: u32,
    max_dimension: u32,
) -> Result<(String, u32, u32), ImageError> {
    let img = image::load_from_memory(data)?;
    blurhash_from_image(img, components_x, components_y, max_dimension)
}

/// Check dimensions before allocating the decoded bitmap. Decoder limits are
/// also supplied as a best-effort bound on its intermediate allocations.
pub fn image_bytes_to_blurhash_bounded(
    data: &[u8],
    components_x: u32,
    components_y: u32,
    max_dimension: u32,
    max_pixels: u64,
) -> Result<(String, u32, u32), ImageError> {
    let (width, height) = image::ImageReader::new(Cursor::new(data))
        .with_guessed_format()?
        .into_dimensions()?;
    if width == 0
        || height == 0
        || width > 16384
        || height > 16384
        || u64::from(width) * u64::from(height) > max_pixels
    {
        return Err(ImageError::Limits(image::error::LimitError::from_kind(
            image::error::LimitErrorKind::DimensionError,
        )));
    }
    let mut reader = image::ImageReader::new(Cursor::new(data)).with_guessed_format()?;
    let mut limits = image::Limits::default();
    limits.max_image_width = Some(16384);
    limits.max_image_height = Some(16384);
    limits.max_alloc = Some(64 * 1024 * 1024);
    reader.limits(limits);
    blurhash_from_image(reader.decode()?, components_x, components_y, max_dimension)
}

fn blurhash_from_image(
    img: DynamicImage,
    components_x: u32,
    components_y: u32,
    max_dimension: u32,
) -> Result<(String, u32, u32), ImageError> {
    let (width, height) = img.dimensions();
    let mut rgba = img.to_rgba8();
    if width.max(height) > max_dimension {
        let dyn_img = DynamicImage::ImageRgba8(rgba);
        let resized = dyn_img.thumbnail(max_dimension, max_dimension);
        rgba = resized.to_rgba8();
    }
    let (encode_width, encode_height) = rgba.dimensions();

    let mut flattened = Vec::with_capacity((rgba.width() * rgba.height() * 4) as usize);
    for pixel in rgba.pixels() {
        let [r, g, b, a] = pixel.0;
        if a == 255 {
            flattened.extend_from_slice(&[r, g, b, 255]);
            continue;
        }
        let alpha = a as u16;
        let inv_alpha = 255u16.saturating_sub(alpha);
        let rr = ((r as u16 * alpha + 255u16 * inv_alpha) / 255) as u8;
        let gg = ((g as u16 * alpha + 255u16 * inv_alpha) / 255) as u8;
        let bb = ((b as u16 * alpha + 255u16 * inv_alpha) / 255) as u8;
        flattened.extend_from_slice(&[rr, gg, bb, 255]);
    }

    let blurhash = encode(
        components_x,
        components_y,
        encode_width,
        encode_height,
        &flattened,
    )
    .map_err(|err| ImageError::IoError(std::io::Error::other(err.to_string())))?;
    Ok((blurhash, width, height))
}

pub fn image_file_to_blurhash(
    src_path: impl AsRef<Path>,
    components_x: u32,
    components_y: u32,
    max_dimension: u32,
) -> Result<(String, u32, u32), ImageError> {
    let data = std::fs::read(src_path)?;
    image_bytes_to_blurhash(&data, components_x, components_y, max_dimension)
}

#[cfg(test)]
#[path = "../../tests/unit/shared/images.rs"]
mod tests;
