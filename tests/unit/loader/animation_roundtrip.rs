use super::*;
use rand::{rngs::SmallRng, RngExt, SeedableRng};

#[test]
fn generated_gif_round_trips() {
    for seed in 0..32 {
        check_animation(seed);
    }
}

#[test]
#[ignore = "extended lossless regression suite, run with --ignored"]
fn extended_gif_round_trips() {
    for seed in 32..4096 {
        check_animation(seed);
    }
}

// Build the expected timeline directly from pixel writes, without decoding the GIF.
// An encoder may merge adjacent identical frames, but not change their total duration.
fn check_animation(seed: u64) {
    let mut rng = SmallRng::seed_from_u64(seed);
    let w = rng.random_range(3..=32usize);
    let h = rng.random_range(3..=32usize);
    let mut canvas = vec![[0u8; 4]; w * h];
    let mut expected = Vec::new();
    let palette: [u8; 24] = rng.random();
    let mut frames = vec![];
    let mut elapsed = 0;
    for i in 0..12 {
        let left = rng.random_range(0..w);
        let top = rng.random_range(0..h);
        let width = rng.random_range(1..=w - left);
        let height = rng.random_range(1..=h - top);
        let local = rng.random::<bool>().then(|| rng.random::<[u8; 24]>());
        let colors = local.as_ref().unwrap_or(&palette);
        let dispose = match rng.random_range(0..4) {
            0 => DisposalMethod::Any,
            1 => DisposalMethod::Keep,
            2 => DisposalMethod::Previous,
            _ => DisposalMethod::Background,
        };
        let delay = [0, 1, 2, 4, 7, 23, 100, 65535][rng.random_range(0..8)];
        let transparent = rng.random::<bool>().then_some(0);
        let before = canvas.clone();
        let mut pixels = vec![];
        for y in top..top + height {
            for x in left..left + width {
                let index = if i < 2 {
                    i + 1
                } else {
                    rng.random_range(0..8u8)
                };
                pixels.push(index);
                if transparent != Some(index) {
                    let p = usize::from(index) * 3;
                    canvas[y * w + x] = [colors[p], colors[p + 1], colors[p + 2], 255];
                }
            }
        }
        let interlaced = rng.random::<bool>();
        if interlaced {
            let rows = pixels;
            pixels = vec![];
            for (start, step) in [(0, 8), (4, 8), (2, 4), (1, 2)] {
                for y in (start..height).step_by(step) {
                    pixels.extend_from_slice(&rows[y * width..(y + 1) * width]);
                }
            }
        }
        frames.push(Frame {
            left: left as u16,
            top: top as u16,
            width: width as u16,
            height: height as u16,
            palette: local.map(Vec::from),
            dispose,
            delay,
            transparent,
            interlaced,
            buffer: Cow::Owned(pixels),
            ..Default::default()
        });
        elapsed += if delay <= 1 {
            100
        } else {
            i32::from(delay) * 10
        };
        expected.push((elapsed, canvas.concat()));
        match dispose {
            DisposalMethod::Previous => canvas = before,
            DisposalMethod::Background => {
                for y in top..top + height {
                    canvas[y * w + left..y * w + left + width].fill([0; 4]);
                }
            }
            _ => {}
        }
    }

    let mut input = vec![];
    let repeats = rng.random_range(0..65535u16);
    {
        let mut writer = gif::Encoder::new(&mut input, w as u16, h as u16, &palette).unwrap();
        writer
            .set_repeat(if repeats == 0 {
                Repeat::Infinite
            } else {
                Repeat::Finite(repeats)
            })
            .unwrap();
        for frame in frames {
            writer.write_frame(&frame).unwrap();
        }
    }
    for pass in 1..=2 {
        input =
            convert(&input, &LIMITS).unwrap_or_else(|e| panic!("seed {seed}, pass {pass}: {e}"));
        let reader = image_webp::WebPDecoder::new(Cursor::new(&input)).unwrap();
        assert_eq!(reader.dimensions(), (w as u32, h as u32));
        assert_eq!(
            reader.loop_duration(),
            elapsed as u64,
            "seed {seed}, pass {pass}"
        );
        match reader.loop_count() {
            image_webp::LoopCount::Forever => assert_eq!(repeats, 0),
            image_webp::LoopCount::Times(n) => assert_eq!(n.get(), repeats + 1),
        }
        let mut output = Decoder::new_with_options(
            &input,
            DecoderOptions {
                use_threads: false,
                ..Default::default()
            },
        )
        .unwrap()
        .into_iter();
        let mut actual = output.next().unwrap();
        let mut start = 0;
        for (end, rgba) in &expected {
            while actual.timestamp() <= start {
                actual = output.next().unwrap();
            }
            assert!(
                actual.data() == rgba,
                "pixel mismatch at {start} ms, seed {seed}, pass {pass}"
            );
            assert!(
                actual.timestamp() >= *end,
                "frame ended early, seed {seed}, pass {pass}"
            );
            start = *end;
        }
        assert_eq!(actual.timestamp(), elapsed);
        assert!(output.next().is_none());
    }
}
