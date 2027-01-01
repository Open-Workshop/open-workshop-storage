use super::*;
use gif::{DisposalMethod, Frame, Repeat};
use std::borrow::Cow;

#[path = "animation_roundtrip.rs"]
mod roundtrip;

const LIMITS: ImageLimits = ImageLimits {
    source_bytes: 32 << 20,
    output_bytes: 64 << 20,
    pixels: 8_388_608,
};

fn gif_bytes(size: (u16, u16), repeat: Option<Repeat>, frames: &[Frame<'_>]) -> Vec<u8> {
    let mut bytes = vec![];
    {
        let palette = [255, 0, 0, 0, 255, 0, 0, 0, 255, 0, 0, 0];
        let mut writer = gif::Encoder::new(&mut bytes, size.0, size.1, &palette).unwrap();
        if let Some(repeat) = repeat {
            writer.set_repeat(repeat).unwrap();
        }
        for frame in frames {
            writer.write_frame(frame).unwrap();
        }
    }
    bytes
}

fn frame(left: u16, pixels: &[u8], delay: u16, dispose: DisposalMethod) -> Frame<'_> {
    Frame {
        width: pixels.len() as u16,
        height: 1,
        left,
        dispose,
        delay,
        buffer: Cow::Borrowed(pixels),
        transparent: Some(3),
        ..Default::default()
    }
}

#[test]
fn gif_delta_frames_preserve_pixels_disposal_timing_and_repeats() {
    let input = gif_bytes(
        (2, 1),
        Some(Repeat::Finite(2)),
        &[
            frame(0, &[0, 1], 5, DisposalMethod::Keep),
            frame(1, &[2], 7, DisposalMethod::Previous),
            frame(0, &[2, 3], 8, DisposalMethod::Background),
            frame(1, &[0], 11, DisposalMethod::Keep),
        ],
    );
    let webp = convert(&input, &LIMITS).unwrap();
    let reuploaded = convert(&webp, &LIMITS).unwrap();
    for data in [&webp, &reuploaded] {
        assert!(data.windows(4).any(|chunk| chunk == b"VP8L"));
        assert!(!data.windows(4).any(|chunk| chunk == b"VP8 "));
        let reader = image_webp::WebPDecoder::new(Cursor::new(data)).unwrap();
        assert_eq!(reader.dimensions(), (2, 1));
        assert_eq!(reader.num_frames(), 4);
        assert_eq!(reader.background_color_hint(), Some([0, 0, 255, 255]));
        assert!(matches!(reader.loop_count(), image_webp::LoopCount::Times(n) if n.get() == 3));
        let red = [255, 0, 0, 255];
        let green = [0, 255, 0, 255];
        let blue = [0, 0, 255, 255];
        let mut frames = Decoder::new(data).unwrap().into_iter();
        for (timestamp, expected) in [
            (50, [red, green]),
            (120, [red, blue]),
            (200, [blue, green]),
            (310, [[0; 4], red]),
        ] {
            let frame = frames.next().unwrap();
            assert_eq!(frame.timestamp(), timestamp);
            assert_eq!(frame.data(), expected.concat());
        }
        assert!(frames.next().is_none());
        let (_, w, h) =
            crate::shared::images::image_bytes_to_blurhash_bounded(data, 2, 1, 32, LIMITS.pixels)
                .unwrap();
        assert_eq!((w, h), (2, 1));
    }
}

#[test]
fn gif_short_delays_and_default_loop_match_browser_playback() {
    for repeat in [None, Some(Repeat::Infinite)] {
        let input = gif_bytes(
            (1, 1),
            repeat,
            &[
                frame(0, &[0], 0, DisposalMethod::Keep),
                frame(0, &[1], 1, DisposalMethod::Keep),
            ],
        );
        let data = convert(&input, &LIMITS).unwrap();
        let data = convert(&data, &LIMITS).unwrap();
        let mut reader = image_webp::WebPDecoder::new(Cursor::new(data)).unwrap();
        match reader.loop_count() {
            image_webp::LoopCount::Forever => assert!(repeat.is_some()),
            image_webp::LoopCount::Times(n) => {
                assert!(repeat.is_none());
                assert_eq!(n.get(), 1);
            }
        }
        let mut canvas = vec![0; reader.output_buffer_size().unwrap()];
        for _ in 0..2 {
            assert_eq!(reader.read_frame(&mut canvas).unwrap(), 100);
        }
    }
}

#[test]
fn single_frame_gif_becomes_static_lossless_webp() {
    let input = gif_bytes((1, 1), None, &[frame(0, &[0], 0, DisposalMethod::Keep)]);
    let data = convert(&input, &LIMITS).unwrap();
    assert_eq!(
        image::guess_format(&data).unwrap(),
        image::ImageFormat::WebP
    );
    assert!(!image_webp::WebPDecoder::new(Cursor::new(&data))
        .unwrap()
        .is_animated());
    assert_eq!(
        image::load_from_memory(&data)
            .unwrap()
            .to_rgba8()
            .into_raw(),
        [255, 0, 0, 255]
    );
}

#[test]
fn reject_invalid_over_budget_or_truncated_gifs() {
    let pixel = frame(0, &[0], 5, DisposalMethod::Keep);
    let gif = |size, count| gif_bytes(size, None, &vec![pixel.clone(); count]);
    for data in [
        gif((1, 1), 0),
        gif((16384, 1), 1),
        gif((2000, 2000), 2),
        gif((1, 1), MAX_FRAMES as usize + 1),
        gif((1920, 1080), 100),
        gif_bytes((1, 1), None, &[frame(1, &[0], 5, DisposalMethod::Keep)]),
    ] {
        assert!(convert(&data, &LIMITS).is_err());
    }
    let data = gif((2, 2), 2);
    assert!(convert(&data[..data.len() - 3], &LIMITS).is_err());
    for limits in [
        ImageLimits {
            pixels: 3,
            ..LIMITS
        },
        ImageLimits {
            source_bytes: 8,
            ..LIMITS
        },
        ImageLimits {
            output_bytes: 8,
            ..LIMITS
        },
    ] {
        assert!(convert(&data, &limits).is_err());
    }
}
