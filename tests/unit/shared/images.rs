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

#[test]
fn bounded_webp_conversion_preserves_alpha_and_enforces_limits() {
    let pixels = [
        20, 40, 60, 0, 120, 140, 160, 128, 220, 230, 240, 255, 1, 2, 3, 64,
    ];
    let mut source = Vec::new();
    WebPEncoder::new_lossless(&mut source)
        .encode(&pixels, 2, 2, ColorType::Rgba8.into())
        .unwrap();
    let converted = image_bytes_to_webp_bounded(&source, 4, 1024).unwrap();
    let decoded = image::load_from_memory(&converted).unwrap().to_rgba8();
    assert_eq!(decoded.get_pixel(1, 0).0, [120, 140, 160, 128]);
    assert_eq!(decoded.get_pixel(0, 1).0, [220, 230, 240, 255]);
    assert!(image_bytes_to_webp_bounded(&source, 3, 1024).is_err());
    assert!(image_bytes_to_webp_bounded(&source, 4, 1).is_err());
    assert!(image_bytes_to_webp_bounded(b"not an image", 4, 1024).is_err());
}

#[test]
fn bounded_webp_conversion_accepts_png_and_jpeg() {
    let image =
        DynamicImage::ImageRgb8(image::RgbImage::from_pixel(2, 2, image::Rgb([30, 80, 120])));
    for format in [image::ImageFormat::Png, image::ImageFormat::Jpeg] {
        let mut source = Cursor::new(Vec::new());
        image.write_to(&mut source, format).unwrap();
        let converted = image_bytes_to_webp_bounded(source.get_ref(), 4, 4096).unwrap();
        assert_eq!(
            image::load_from_memory(&converted).unwrap().dimensions(),
            (2, 2)
        );
    }
}

#[test]
fn blurhash_matches_pixels_composited_onto_white() {
    let source =
        image::RgbaImage::from_raw(3, 1, vec![42, 21, 10, 0, 0, 255, 0, 128, 9, 8, 7, 255])
            .unwrap();
    let expected = encode(
        3,
        1,
        3,
        1,
        &[255, 255, 255, 255, 127, 255, 127, 255, 9, 8, 7, 255],
    )
    .unwrap();
    assert_eq!(
        blurhash_from_image(DynamicImage::ImageRgba8(source), 3, 1, 64).unwrap(),
        (expected, 3, 1)
    );
}
