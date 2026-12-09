//! Images with an alpha channel, flattened onto white before `img2pdf`.
//!
//! `img2pdf` refuses (or keeps as a soft mask) an alpha channel, and OCR of a
//! transparent page sees black where a viewer shows white. A PNG, WebP, GIF,
//! BMP or single-page TIFF whose pixels are not all opaque is therefore
//! decoded, laid onto white and written as an RGB PNG that keeps the image's
//! resolution (pixels per inch), so the page keeps its size. Everything else
//! (JPEG, opaque images, multi-page TIFF, animated GIF, WebP or PNG, files the
//! decoder does not read, images above about 100 megapixels) goes to
//! `img2pdf` as it is.
//!
//! The file is untrusted. The drone decodes it in a child process of its own
//! (`i3cm-drone --extract flatten …`) with limits on CPU time, address space
//! and file size, as it reads archives; inside, the header is read first and
//! the decoder runs with explicit limits on width, height and memory. A child
//! that dies or runs out of its limits leaves the image as it is: the job goes
//! on with the original, it is not tried again.

use image::codecs::gif::GifDecoder;
use image::codecs::png::PngDecoder;
use image::codecs::webp::WebPDecoder;
use image::{AnimationDecoder, DynamicImage, ImageDecoder, ImageFormat, ImageReader, Limits, RgbImage, Rgba};
use std::fs::File;
use std::io::{BufReader, BufWriter, Read};
use std::path::{Path, PathBuf};
#[cfg(not(test))]
use std::time::{Duration, Instant};

/// Extensions whose formats may carry an alpha channel.
const MAY_HAVE_ALPHA: &[&str] = &["png", "webp", "gif", "bmp", "tif", "tiff"];

/// Largest image decoded here, in pixels (about 100 megapixels): the file
/// is untrusted, and a few bytes may declare a huge canvas. A larger image
/// goes to `img2pdf` as it is.
const MAX_PIXELS: u64 = 100_000_000;
/// Longest side decoded here.
const MAX_SIDE: u32 = 50_000;
/// Memory the decoder may take: the RGBA image of [`MAX_PIXELS`] and some.
const MAX_ALLOC: u64 = 512 << 20;
/// Limits of the child process: CPU seconds, address space, largest file.
#[cfg(not(test))]
const CHILD_CPU_S: u64 = 120;
#[cfg(not(test))]
const CHILD_MEMORY: u64 = 2 << 30;
const CHILD_FILE: u64 = 1 << 30;

/// The kind after `--extract` that runs [`child_main`].
pub const KIND: &str = "flatten";

/// What became of an image.
#[derive(Debug, PartialEq)]
pub enum Flat {
    /// The flattened copy (`flat.png` in the output directory).
    Done(PathBuf),
    /// Needs no flattening, or is not decoded here: goes as it is.
    AsIs,
    /// The child died or ran out of its limits: goes as it is.
    #[cfg_attr(test, allow(dead_code))]
    Failed(String),
}

fn limits() -> Limits {
    let mut limits = Limits::default();
    limits.max_image_width = Some(MAX_SIDE);
    limits.max_image_height = Some(MAX_SIDE);
    limits.max_alloc = Some(MAX_ALLOC);
    limits
}

fn open(input: &Path) -> Option<BufReader<File>> {
    Some(BufReader::new(File::open(input).ok()?))
}

fn reader(input: &Path) -> Option<ImageReader<BufReader<File>>> {
    let mut r = ImageReader::new(open(input)?).with_guessed_format().ok()?;
    r.limits(limits());
    Some(r)
}

/// Flattens `input` in a child process with limits; the copy goes to
/// `out_dir`. Formats that cannot carry alpha start no child.
#[cfg(not(test))]
pub fn in_child(input: &Path, ext: &str, out_dir: &Path) -> Flat {
    use std::process::{Command, Stdio};
    if !MAY_HAVE_ALPHA.contains(&ext) {
        return Flat::AsIs;
    }
    let exe = match std::env::current_exe() {
        Ok(e) => e,
        Err(e) => return Flat::Failed(format!("own executable not found: {e}")),
    };
    let mut c = match Command::new(exe)
        .arg(crate::container::EXTRACT_ARG)
        .arg(KIND)
        .arg(input)
        .arg(out_dir)
        .arg(ext)
        .arg(CHILD_CPU_S.to_string())
        .arg(CHILD_MEMORY.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .env_clear()
        .env(crate::container::PARENT_ENV, std::process::id().to_string())
        .spawn()
    {
        Ok(c) => c,
        Err(e) => return Flat::Failed(format!("not started: {e}")),
    };
    let mut so = c.stdout.take();
    let out_t = std::thread::spawn(move || {
        let mut s = String::new();
        if let Some(o) = so.as_mut() {
            let _ = o.take(4096).read_to_string(&mut s);
        }
        s
    });
    let wall = Instant::now() + Duration::from_secs(CHILD_CPU_S * 2 + 10);
    let status = loop {
        match c.try_wait() {
            Ok(Some(s)) => break Some(s),
            Ok(None) if Instant::now() >= wall => {
                let _ = c.kill();
                let _ = c.wait();
                return Flat::Failed("ran out of time".into());
            }
            Ok(None) => std::thread::sleep(Duration::from_millis(20)),
            Err(_) => break None,
        }
    };
    let said = out_t.join().unwrap_or_default();
    match status {
        Some(s) if s.success() => {
            let out = out_dir.join("flat.png");
            match said.trim() {
                // a plain file the child wrote, not a link it set
                "flat" if std::fs::symlink_metadata(&out).is_ok_and(|m| m.file_type().is_file()) => Flat::Done(out),
                "as-is" => Flat::AsIs,
                other => Flat::Failed(format!("unexpected answer {:?}", other.chars().take(40).collect::<String>())),
            }
        }
        Some(s) => Flat::Failed(format!("ended with {s}")),
        None => Flat::Failed("could not be awaited".into()),
    }
}

/// In unit tests the test binary is no drone: the same work in-process.
#[cfg(test)]
pub fn in_child(input: &Path, ext: &str, out_dir: &Path) -> Flat {
    match onto_white(input, ext, out_dir) {
        Some(p) => Flat::Done(p),
        None => Flat::AsIs,
    }
}

/// `i3cm-drone --extract flatten IN OUT_DIR EXT CPU_S MEMORY`: the child.
/// Sets its limits, flattens and prints `flat` or `as-is`.
pub fn child_main(args: &[String]) -> ! {
    let fail = |m: &str| -> ! {
        eprintln!("i3cm-drone --extract flatten: {m}");
        std::process::exit(2)
    };
    let [input, out, ext, cpu, memory] = args else { fail("usage: --extract flatten IN OUT_DIR EXT CPU_S MEMORY") };
    let cpu: u64 = cpu.parse().unwrap_or_else(|_| fail("CPU seconds"));
    let memory: u64 = memory.parse().unwrap_or_else(|_| fail("memory bytes"));
    if let Err(e) = crate::container::restrict_self(cpu, memory, CHILD_FILE) {
        fail(&format!("limits not set: {e}"));
    }
    let said = if onto_white(Path::new(input), ext, Path::new(out)).is_some() { "flat" } else { "as-is" };
    println!("{said}");
    std::process::exit(0)
}

/// The flattened copy of `input` (`flat.png` in `out_dir`), or `None` when
/// the image needs none or is not decoded here.
pub fn onto_white(input: &Path, ext: &str, out_dir: &Path) -> Option<PathBuf> {
    if !MAY_HAVE_ALPHA.contains(&ext) {
        return None;
    }
    // The header first: a canvas too large is not decoded at all.
    let (w, h) = reader(input)?.into_dimensions().ok()?;
    if w == 0 || h == 0 || w as u64 * h as u64 > MAX_PIXELS {
        return None;
    }
    let r = reader(input)?;
    let format = r.format()?;
    if format == ImageFormat::Tiff && !single_page(input) {
        return None;
    }
    // One frame of many is not the image: an animation goes as it is.
    if animated(input, format) {
        return None;
    }
    let ppm = pixels_per_metre(input, format);
    let img = r.decode().ok()?;
    let flat = flatten(&img)?;
    drop(img);
    std::fs::create_dir_all(out_dir).ok()?;
    let out = out_dir.join("flat.png");
    write_png(&out, &flat, ppm)?;
    Some(out)
}

/// A PNG copy of a single-page image (`in.png` in `out_dir`), for a tool
/// that does not read the image's own type. The header is read first and the
/// decoder runs with the limits above. Fails for a TIFF of more than one
/// page, an animation, an image above the limits and anything not decoded
/// here (JPEG among them: the decoder is not built in).
pub fn to_png(input: &Path, out_dir: &Path) -> Result<PathBuf, String> {
    let (w, h) = reader(input).ok_or("not readable")?.into_dimensions().map_err(|e| format!("not decoded: {e}"))?;
    if w == 0 || h == 0 || w as u64 * h as u64 > MAX_PIXELS {
        return Err(format!("{w}x{h} pixels, beyond the limit"));
    }
    let r = reader(input).ok_or("not readable")?;
    let format = r.format().ok_or("unknown format")?;
    if format == ImageFormat::Tiff && !single_page(input) {
        return Err("a TIFF of more than one page".into());
    }
    if animated(input, format) {
        return Err("more than one frame".into());
    }
    let ppm = pixels_per_metre(input, format);
    let img = r.decode().map_err(|e| format!("not decoded: {e}"))?;
    let rgb = flatten(&img).unwrap_or_else(|| img.to_rgb8());
    drop(img);
    std::fs::create_dir_all(out_dir).map_err(|e| format!("work directory: {e}"))?;
    let out = out_dir.join("in.png");
    write_png(&out, &rgb, ppm).ok_or("PNG not written")?;
    Ok(out)
}

/// Whether a GIF, WebP or PNG holds more than one frame (an unreadable one
/// counts as animated: it is left alone).
fn animated(input: &Path, format: ImageFormat) -> bool {
    let Some(r) = open(input) else { return true };
    match format {
        ImageFormat::Png => PngDecoder::with_limits(r, limits()).and_then(|d| d.is_apng()).unwrap_or(true),
        ImageFormat::WebP => WebPDecoder::new(r).map(|d| d.has_animation()).unwrap_or(true),
        ImageFormat::Gif => match GifDecoder::new(r) {
            Ok(mut d) => d.set_limits(limits()).is_err() || d.into_frames().take(2).count() > 1,
            Err(_) => true,
        },
        _ => false,
    }
}

/// The image laid onto white, or `None` when every pixel is opaque.
fn flatten(img: &DynamicImage) -> Option<RgbImage> {
    if !img.color().has_alpha() {
        return None;
    }
    // 8-bit RGBA is used where it lies; other formats with alpha (grey with
    // alpha, 16 bits, float) are converted once.
    let owned;
    let rgba = match img.as_rgba8() {
        Some(r) => r,
        None => {
            owned = img.to_rgba8();
            &owned
        }
    };
    if rgba.pixels().all(|p| p[3] == u8::MAX) {
        return None;
    }
    let blend = |p: &Rgba<u8>, c: usize| {
        let a = p[3] as u32;
        ((p[c] as u32 * a + 255 * (255 - a) + 127) / 255) as u8
    };
    Some(RgbImage::from_fn(rgba.width(), rgba.height(), |x, y| {
        let p = rgba.get_pixel(x, y);
        image::Rgb([blend(p, 0), blend(p, 1), blend(p, 2)])
    }))
}

/// The resolution an image names, in pixels per metre (PNG `pHYs`, TIFF
/// `XResolution`/`YResolution`, BMP header); `None` when it names none.
fn pixels_per_metre(input: &Path, format: ImageFormat) -> Option<(u32, u32)> {
    let sane = |x: f64, y: f64| (x >= 1.0 && y >= 1.0 && x < 1e6 && y < 1e6).then(|| (x.round() as u32, y.round() as u32));
    match format {
        ImageFormat::Png => {
            let r = png::Decoder::new(open(input)?).read_info().ok()?;
            let d = r.info().pixel_dims?;
            (d.unit == png::Unit::Meter).then_some(())?;
            sane(d.xppu as f64, d.yppu as f64)
        }
        ImageFormat::Tiff => {
            use tiff::decoder::ifd::Value;
            use tiff::tags::Tag;
            let mut d = tiff::decoder::Decoder::new(open(input)?).ok()?;
            let mut res = |t: Tag| match d.find_tag(t).ok()?? {
                Value::Rational(n, q) if q > 0 => Some(n as f64 / q as f64),
                _ => None,
            };
            let (x, y) = (res(Tag::XResolution)?, res(Tag::YResolution)?);
            let per_metre = match d.find_tag_unsigned::<u16>(Tag::ResolutionUnit).ok().flatten().unwrap_or(2) {
                2 => 1.0 / 0.0254,
                3 => 100.0,
                _ => return None,
            };
            sane(x * per_metre, y * per_metre)
        }
        ImageFormat::Bmp => {
            let mut h = [0u8; 46];
            open(input)?.read_exact(&mut h).ok()?;
            let at = |i: usize| i32::from_le_bytes([h[i], h[i + 1], h[i + 2], h[i + 3]]) as f64;
            (u32::from_le_bytes([h[14], h[15], h[16], h[17]]) >= 40).then_some(())?;
            sane(at(38), at(42))
        }
        _ => None,
    }
}

/// Writes an RGB PNG with the resolution, when there is one.
fn write_png(out: &Path, img: &RgbImage, ppm: Option<(u32, u32)>) -> Option<()> {
    let mut e = png::Encoder::new(BufWriter::new(File::create(out).ok()?), img.width(), img.height());
    e.set_color(png::ColorType::Rgb);
    e.set_depth(png::BitDepth::Eight);
    if let Some((x, y)) = ppm {
        e.set_pixel_dims(Some(png::PixelDimensions { xppu: x, yppu: y, unit: png::Unit::Meter }));
    }
    let mut w = e.write_header().ok()?;
    w.write_image_data(img.as_raw()).ok()?;
    w.finish().ok()
}

/// Whether a TIFF has exactly one page. Only the link to a second page is
/// looked at, never a chain of them: a file may name endless pages.
fn single_page(input: &Path) -> bool {
    let Some(f) = open(input) else { return false };
    match tiff::decoder::Decoder::new(f) {
        Ok(d) => !d.more_images(),
        Err(_) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use image::{Rgba, RgbaImage};

    #[test]
    fn a_transparent_png_is_laid_onto_white() {
        let dir = std::env::temp_dir().join(format!("flatten-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let mut img = RgbaImage::new(3, 1);
        img.put_pixel(0, 0, Rgba([0, 0, 0, 0])); // fully transparent black
        img.put_pixel(1, 0, Rgba([0, 0, 0, 255])); // opaque black
        img.put_pixel(2, 0, Rgba([0, 0, 0, 128])); // half transparent black
        let p = dir.join("in.png");
        img.save(&p).unwrap();
        let out = onto_white(&p, "png", &dir).expect("flattened");
        let back = image::open(&out).unwrap();
        assert!(!back.color().has_alpha());
        let rgb = back.to_rgb8();
        assert_eq!(rgb.get_pixel(0, 0).0, [255, 255, 255]);
        assert_eq!(rgb.get_pixel(1, 0).0, [0, 0, 0]);
        assert_eq!(rgb.get_pixel(2, 0).0, [127, 127, 127]);
        // opaque RGBA and a JPEG name: left as they are
        let mut opaque = RgbaImage::new(2, 2);
        opaque.pixels_mut().for_each(|p| *p = Rgba([10, 20, 30, 255]));
        let q = dir.join("opaque.png");
        opaque.save(&q).unwrap();
        assert!(onto_white(&q, "png", &dir.join("o")).is_none());
        assert!(onto_white(&p, "jpg", &dir.join("j")).is_none());
        // not an image: left to img2pdf, which reports it
        let junk = dir.join("junk.png");
        std::fs::write(&junk, b"not a png").unwrap();
        assert!(onto_white(&junk, "png", &dir.join("x")).is_none());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    fn transparent() -> RgbaImage {
        let mut img = RgbaImage::new(2, 1);
        img.put_pixel(0, 0, Rgba([0, 0, 0, 0]));
        img.put_pixel(1, 0, Rgba([0, 0, 0, 255]));
        img
    }

    #[test]
    fn gif_webp_and_single_page_tiff_are_flattened() {
        let dir = std::env::temp_dir().join(format!("flatten-fmt-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        for (ext, fmt) in [("gif", ImageFormat::Gif), ("webp", ImageFormat::WebP), ("tif", ImageFormat::Tiff)] {
            let p = dir.join(format!("in.{ext}"));
            transparent().save_with_format(&p, fmt).unwrap();
            let out = onto_white(&p, ext, &dir.join(ext)).unwrap_or_else(|| panic!("{ext} flattened"));
            let rgb = image::open(&out).unwrap().to_rgb8();
            assert_eq!((rgb.get_pixel(0, 0).0, rgb.get_pixel(1, 0).0), ([255, 255, 255], [0, 0, 0]), "{ext}");
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A PNG chunk with its CRC.
    fn chunk(kind: &[u8], data: &[u8]) -> Vec<u8> {
        let mut crc = 0xFFFF_FFFFu32;
        for b in kind.iter().chain(data) {
            crc ^= *b as u32;
            for _ in 0..8 {
                crc = if crc & 1 != 0 { (crc >> 1) ^ 0xEDB8_8320 } else { crc >> 1 };
            }
        }
        let mut c = (data.len() as u32).to_be_bytes().to_vec();
        c.extend_from_slice(kind);
        c.extend_from_slice(data);
        c.extend_from_slice(&(!crc).to_be_bytes());
        c
    }

    #[test]
    fn a_small_file_declaring_a_huge_canvas_is_not_decoded() {
        let dir = std::env::temp_dir().join(format!("flatten-bomb-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        // 60,000 × 60,000 RGBA declared in a file of a few dozen bytes
        let mut ihdr = 60_000u32.to_be_bytes().to_vec();
        ihdr.extend_from_slice(&60_000u32.to_be_bytes());
        ihdr.extend_from_slice(&[8, 6, 0, 0, 0]);
        let mut png = b"\x89PNG\r\n\x1a\n".to_vec();
        png.extend(chunk(b"IHDR", &ihdr));
        png.extend(chunk(b"IDAT", &[0x78, 0x9c, 0x03, 0x00, 0x00, 0x00, 0x00, 0x01]));
        png.extend(chunk(b"IEND", &[]));
        let p = dir.join("bomb.png");
        std::fs::write(&p, &png).unwrap();
        assert!(onto_white(&p, "png", &dir.join("o")).is_none(), "left to img2pdf");
        // 20,000 × 20,000 is within one side but above the pixel limit
        let mut ihdr = 20_000u32.to_be_bytes().to_vec();
        ihdr.extend_from_slice(&20_000u32.to_be_bytes());
        ihdr.extend_from_slice(&[8, 6, 0, 0, 0]);
        let mut png = b"\x89PNG\r\n\x1a\n".to_vec();
        png.extend(chunk(b"IHDR", &ihdr));
        png.extend(chunk(b"IEND", &[]));
        std::fs::write(&p, &png).unwrap();
        assert!(onto_white(&p, "png", &dir.join("o")).is_none());
        assert!(!dir.join("o").exists());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    fn dir(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("flatten-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    #[test]
    fn an_animation_goes_as_it_is() {
        let d = dir("anim");
        // a GIF of two frames
        let p = d.join("a.gif");
        {
            let mut enc = image::codecs::gif::GifEncoder::new(std::fs::File::create(&p).unwrap());
            let frames = (0..2).map(|_| image::Frame::new(transparent()));
            enc.encode_frames(frames).unwrap();
        }
        assert!(onto_white(&p, "gif", &d.join("g")).is_none(), "animated GIF");
        // an APNG of two frames
        let p = d.join("a.png");
        {
            let mut e = png::Encoder::new(std::fs::File::create(&p).unwrap(), 2, 1);
            e.set_color(png::ColorType::Rgba);
            e.set_depth(png::BitDepth::Eight);
            e.set_animated(2, 0).unwrap();
            let mut w = e.write_header().unwrap();
            w.write_image_data(transparent().as_raw()).unwrap();
            w.write_image_data(transparent().as_raw()).unwrap();
            w.finish().unwrap();
        }
        assert!(onto_white(&p, "png", &d.join("p")).is_none(), "APNG");
        // a GIF of one frame is flattened
        let p = d.join("one.gif");
        transparent().save_with_format(&p, ImageFormat::Gif).unwrap();
        assert!(onto_white(&p, "gif", &d.join("o")).is_some());
        std::fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn the_resolution_is_kept() {
        let d = dir("dpi");
        let p = d.join("in.png");
        {
            let mut e = png::Encoder::new(std::fs::File::create(&p).unwrap(), 2, 1);
            e.set_color(png::ColorType::Rgba);
            e.set_depth(png::BitDepth::Eight);
            e.set_pixel_dims(Some(png::PixelDimensions { xppu: 11811, yppu: 11811, unit: png::Unit::Meter }));
            let mut w = e.write_header().unwrap();
            w.write_image_data(transparent().as_raw()).unwrap();
            w.finish().unwrap();
        }
        let out = onto_white(&p, "png", &d.join("o")).unwrap();
        let r = png::Decoder::new(BufReader::new(std::fs::File::open(&out).unwrap())).read_info().unwrap();
        let dims = r.info().pixel_dims.expect("pHYs kept");
        assert_eq!((dims.xppu, dims.yppu, dims.unit), (11811, 11811, png::Unit::Meter), "300 dpi");
        // a TIFF at 200 dpi
        let t = d.join("in.tif");
        {
            use tiff::encoder::{colortype, Rational, TiffEncoder};
            let mut enc = TiffEncoder::new(std::fs::File::create(&t).unwrap()).unwrap();
            let mut img = enc.new_image::<colortype::RGBA8>(2, 1).unwrap();
            img.resolution(tiff::tags::ResolutionUnit::Inch, Rational { n: 200, d: 1 });
            img.write_data(transparent().as_raw()).unwrap();
        }
        assert_eq!(pixels_per_metre(&t, ImageFormat::Tiff), Some((7874, 7874)));
        // none named: none written
        let q = d.join("plain.png");
        transparent().save(&q).unwrap();
        let out = onto_white(&q, "png", &d.join("q")).unwrap();
        let r = png::Decoder::new(BufReader::new(std::fs::File::open(&out).unwrap())).read_info().unwrap();
        assert!(r.info().pixel_dims.is_none());
        std::fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn sixteen_bits_and_grey_with_alpha_are_flattened() {
        let d = dir("depth");
        let mut deep = image::ImageBuffer::<Rgba<u16>, Vec<u16>>::new(2, 1);
        deep.put_pixel(0, 0, Rgba([0, 0, 0, 0]));
        deep.put_pixel(1, 0, Rgba([0, 0, 0, u16::MAX]));
        let p = d.join("deep.png");
        DynamicImage::ImageRgba16(deep).save(&p).unwrap();
        let rgb = image::open(onto_white(&p, "png", &d.join("a")).unwrap()).unwrap().to_rgb8();
        assert_eq!((rgb.get_pixel(0, 0).0, rgb.get_pixel(1, 0).0), ([255, 255, 255], [0, 0, 0]), "16 bits");
        let mut grey = image::GrayAlphaImage::new(2, 1);
        grey.put_pixel(0, 0, image::LumaA([0, 0]));
        grey.put_pixel(1, 0, image::LumaA([0, 255]));
        let p = d.join("grey.png");
        grey.save(&p).unwrap();
        let rgb = image::open(onto_white(&p, "png", &d.join("b")).unwrap()).unwrap().to_rgb8();
        assert_eq!((rgb.get_pixel(0, 0).0, rgb.get_pixel(1, 0).0), ([255, 255, 255], [0, 0, 0]), "grey with alpha");
        std::fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn in_child_needs_a_format_with_alpha() {
        assert_eq!(in_child(Path::new("/nonexistent.jpg"), "jpg", Path::new("/nonexistent")), Flat::AsIs);
    }
}
