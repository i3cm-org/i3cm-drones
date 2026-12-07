//! Images with an alpha channel, flattened onto white before `img2pdf`.
//!
//! `img2pdf` refuses (or keeps as a soft mask) an alpha channel, and OCR of a
//! transparent page sees black where a viewer shows white. A PNG, WebP, GIF,
//! BMP or single-page TIFF whose pixels are not all opaque is therefore
//! decoded, laid onto white and written as an RGB PNG. Everything else (JPEG,
//! opaque images, multi-page TIFF, files the decoder does not read, images
//! above about 100 megapixels) goes to `img2pdf` as it is. The file is
//! untrusted: its header is read first, and the decoder runs with explicit
//! limits on width, height and memory.

use image::{DynamicImage, ImageFormat, ImageReader, Limits, RgbImage, Rgba};
use std::io::BufReader;
use std::path::{Path, PathBuf};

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

fn reader(input: &Path) -> Option<ImageReader<BufReader<std::fs::File>>> {
    let mut r = ImageReader::new(BufReader::new(std::fs::File::open(input).ok()?)).with_guessed_format().ok()?;
    let mut limits = Limits::default();
    limits.max_image_width = Some(MAX_SIDE);
    limits.max_image_height = Some(MAX_SIDE);
    limits.max_alloc = Some(MAX_ALLOC);
    r.limits(limits);
    Some(r)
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
    if r.format() == Some(ImageFormat::Tiff) && !single_page(input) {
        return None;
    }
    let img = r.decode().ok()?;
    let flat = flatten(&img)?;
    std::fs::create_dir_all(out_dir).ok()?;
    let out = out_dir.join("flat.png");
    flat.save_with_format(&out, ImageFormat::Png).ok()?;
    Some(out)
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

/// Whether a TIFF has exactly one page. Only the link to a second page is
/// looked at, never a chain of them: a file may name endless pages.
fn single_page(input: &Path) -> bool {
    let Some(f) = std::fs::File::open(input).ok() else { return false };
    match tiff::decoder::Decoder::new(BufReader::new(f)) {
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
}
