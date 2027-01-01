use super::super::settings::ImageLimits;
use anyhow::{ensure, Context};
use std::io::Cursor;
use webp_animation::{
    AnimParams, Decoder, DecoderOptions, Encoder, EncoderOptions, EncodingConfig, EncodingType,
};

// A tiny delta frame can still require compositing and encoding a full canvas.
const MAX_CANVAS_PIXELS: u64 = 2_097_152;
const MAX_FRAMES: u32 = 512;
const MAX_ANIMATION_PIXELS: u64 = 200_000_000;

pub(super) fn convert(data: &[u8], limits: &ImageLimits) -> anyhow::Result<Vec<u8>> {
    ensure!(
        data.len() as u64 <= limits.source_bytes,
        "image source exceeds size limit"
    );
    match image::guess_format(data)? {
        image::ImageFormat::Gif => return convert_gif(data, limits),
        image::ImageFormat::WebP => {
            let reader = image_webp::WebPDecoder::new(Cursor::new(data))?;
            if reader.is_animated() {
                return convert_webp(data, reader, limits);
            }
        }
        _ => {}
    }
    Ok(crate::shared::images::image_bytes_to_webp_bounded(
        data,
        limits.pixels,
        limits.output_bytes,
    )?)
}

fn check_limits((w, h): (u32, u32), frames: u32, limits: &ImageLimits) -> anyhow::Result<()> {
    ensure!(
        (1..=16383).contains(&w) && (1..=16383).contains(&h),
        "invalid WebP dimensions"
    );
    let pixels = u64::from(w) * u64::from(h);
    ensure!(
        pixels <= limits.pixels.min(MAX_CANVAS_PIXELS),
        "animation canvas exceeds pixel limit"
    );
    ensure!(
        (1..=MAX_FRAMES).contains(&frames),
        "invalid animation frame count"
    );
    ensure!(
        pixels * u64::from(frames) <= MAX_ANIMATION_PIXELS,
        "animation exceeds total pixel limit"
    );
    Ok(())
}

fn convert_gif(data: &[u8], limits: &ImageLimits) -> anyhow::Result<Vec<u8>> {
    // Preflight frame rectangles and total work before allocating a canvas or decoding LZW.
    let mut options = gif::DecodeOptions::new();
    options.check_frame_consistency(true);
    options.skip_frame_decoding(true);
    let mut info = options.clone().read_info(data)?;
    let size = (u32::from(info.width()), u32::from(info.height()));
    let mut count = 0;
    let mut transparent = None;
    while let Some(frame) = info.next_frame_info()? {
        ensure!(frame.width > 0 && frame.height > 0, "empty GIF frame");
        if count == 0 {
            transparent = frame.transparent;
        }
        count += 1;
        check_limits(size, count, limits)?;
    }
    ensure!(count > 0, "empty GIF");
    // GIF stores an RGB palette index. WebP stores the background hint in BGRA.
    let background = match info.bg_color() {
        Some(i) if Some(i) == transparent.map(usize::from) => [0; 4],
        Some(i) => match info.global_palette().and_then(|p| p.get(i * 3..i * 3 + 3)) {
            Some(&[r, g, b]) => [b, g, r, 255],
            _ => [255; 4],
        },
        None => [255; 4],
    };
    // GIF counts repeats after the initial play. WebP counts plays, with 0 for infinite.
    let plays = match info.repeat() {
        gif::Repeat::Infinite => 0,
        gif::Repeat::Finite(n) => i32::from(n.saturating_add(1)),
    };
    drop(info);

    options.skip_frame_decoding(false);
    let mut reader = options.read_info(data)?;
    let mut screen = gif_dispose::Screen::new_decoder(&reader);
    let mut output = Animation::new(size, plays)?;
    let mut indices = Vec::new();
    let mut rows = Vec::new();
    while let Some(header) = reader.next_frame_info()? {
        let mut frame = header.clone();
        let width = usize::from(frame.width);
        let height = usize::from(frame.height);
        // gif 0.14 can report a truncated image when LZW runs span multiple
        // short interlaced rows. Decode the full index stream in one read.
        indices.resize(width * height, 0);
        ensure!(reader.fill_buffer(&mut indices)?, "truncated GIF frame");
        let pixels = if frame.interlaced {
            rows.resize(indices.len(), 0);
            let mut source = indices.chunks_exact(width);
            for (start, step) in [(0, 8), (4, 8), (2, 4), (1, 2)] {
                for row in (start..height).step_by(step) {
                    rows[row * width..(row + 1) * width]
                        .copy_from_slice(source.next().context("missing GIF row")?);
                }
            }
            frame.interlaced = false;
            &rows
        } else {
            &indices
        };
        frame.buffer = std::borrow::Cow::Borrowed(pixels);
        screen.blit_frame(&frame)?;
        // Match gif2webp and browser playback for GIF delays of 0 or 1 centisecond.
        let delay = if frame.delay <= 1 {
            100
        } else {
            u32::from(frame.delay) * 10
        };
        output.push(bytemuck::cast_slice(screen.pixels_rgba().buf()), delay)?;
    }
    output.finish(limits, background)
}

fn convert_webp(
    data: &[u8],
    reader: image_webp::WebPDecoder<Cursor<&[u8]>>,
    limits: &ImageLimits,
) -> anyhow::Result<Vec<u8>> {
    check_limits(reader.dimensions(), reader.num_frames(), limits)?;
    ensure!(
        reader.loop_duration() <= i32::MAX as u64,
        "animation duration exceeds limit"
    );
    let plays = match reader.loop_count() {
        image_webp::LoopCount::Forever => 0,
        image_webp::LoopCount::Times(n) => i32::from(n.get()),
    };
    // Use libwebp for compositing too. Other decoders can round opaque channels
    // down by one when blending a delta frame that also has transparent pixels.
    let decoder = Decoder::new_with_options(
        data,
        DecoderOptions {
            use_threads: false,
            ..Default::default()
        },
    )?;
    ensure!(
        decoder.dimensions() == reader.dimensions(),
        "inconsistent WebP dimensions"
    );
    let mut output = Animation::new(reader.dimensions(), plays)?;
    let mut frames = decoder.into_iter();
    let mut previous = 0;
    for _ in 0..reader.num_frames() {
        let frame = frames.next().context("incomplete WebP animation")?;
        let delay = u32::try_from(frame.timestamp() - previous)?;
        output.push(frame.data(), delay.max(1))?;
        previous = frame.timestamp();
    }
    ensure!(
        frames.next().is_none() && u64::try_from(previous)? == reader.loop_duration(),
        "inconsistent WebP animation"
    );
    output.finish(
        limits,
        reader
            .background_color_hint()
            .context("missing WebP background")?,
    )
}

struct Animation {
    encoder: Encoder,
    timestamp_ms: i32,
}

impl Animation {
    fn new(size: (u32, u32), loop_count: i32) -> anyhow::Result<Self> {
        // gif2webp -min_size -m 4 -q 75. In lossless mode quality sets compression effort.
        let options = EncoderOptions {
            minimize_size: true,
            anim_params: AnimParams { loop_count },
            encoding_config: Some(EncodingConfig {
                encoding_type: EncodingType::Lossless,
                quality: 75.0,
                method: 4,
            }),
            ..Default::default()
        };
        Ok(Self {
            encoder: Encoder::new_with_options(size, options)?,
            timestamp_ms: 0,
        })
    }

    fn push(&mut self, pixels: &[u8], delay_ms: u32) -> anyhow::Result<()> {
        self.encoder.add_frame(pixels, self.timestamp_ms)?;
        self.timestamp_ms = self
            .timestamp_ms
            .checked_add(i32::try_from(delay_ms)?)
            .context("animation duration exceeds limit")?;
        Ok(())
    }

    fn finish(self, limits: &ImageLimits, background: [u8; 4]) -> anyhow::Result<Vec<u8>> {
        let encoded = self.encoder.finalize(self.timestamp_ms)?;
        ensure!(
            encoded.len() <= limits.output_bytes,
            "converted WebP exceeds size limit"
        );
        let mut bytes = encoded.to_vec();
        // The binding exposes loop count but not background. For our metadata-free
        // output libwebp writes VP8X followed by ANIM, unless it collapsed to a still.
        if bytes.get(12..16) == Some(b"VP8X") && bytes.get(20).is_some_and(|flags| flags & 2 != 0) {
            ensure!(
                bytes.get(30..38) == Some(b"ANIM\x06\0\0\0"),
                "unexpected WebP animation header"
            );
            bytes
                .get_mut(38..42)
                .context("missing WebP background")?
                .copy_from_slice(&background);
        }
        Ok(bytes)
    }
}

#[cfg(test)]
#[path = "../../../../../tests/unit/loader/animated_images.rs"]
mod tests;
