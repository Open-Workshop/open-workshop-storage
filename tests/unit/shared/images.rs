use super::*;

#[test]
fn webp_decoder_preserves_transparency() {
    let pixels = [
        20, 40, 60, 0, 120, 140, 160, 128, 220, 230, 240, 255, 1, 2, 3, 64,
    ];
    let mut bytes = Vec::new();
    WebPEncoder::new_lossless(&mut bytes)
        .encode(&pixels, 2, 2, ColorType::Rgba8.into())
        .unwrap();
    let decoded = image::load_from_memory(&bytes).unwrap().to_rgba8();
    assert_eq!(decoded.dimensions(), (2, 2));
    // The RGB channels of a fully transparent pixel may be normalized.
    assert_eq!(decoded.get_pixel(0, 0).0[3], 0);
    assert_eq!(decoded.get_pixel(1, 0).0, [120, 140, 160, 128]);
    assert_eq!(decoded.get_pixel(0, 1).0, [220, 230, 240, 255]);
}

#[test]
fn webp_decoder_rejects_invalid_webp() {
    assert!(image::load_from_memory(b"RIFF\x00\x00\x00\x00WEBP").is_err());
}

#[test]
fn decodes_upstream_color_index_regression() {
    let bytes = include_bytes!("../../fixtures/webp-color-index.webp");
    assert!(image_bytes_to_blurhash(bytes, 4, 3, 64).is_ok());
}

#[test]
fn blurhash_rejects_images_above_pixel_limit_before_decoding() {
    let pixels = [255u8; 16];
    let mut bytes = Vec::new();
    WebPEncoder::new_lossless(&mut bytes)
        .encode(&pixels, 2, 2, ColorType::Rgba8.into())
        .unwrap();
    assert!(image_bytes_to_blurhash_bounded(&bytes, 4, 3, 64, 4).is_ok());
    assert!(image_bytes_to_blurhash_bounded(&bytes, 4, 3, 64, 3).is_err());
}
