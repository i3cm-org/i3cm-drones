//! Images with an alpha channel, flattened onto white before `img2pdf`.
//!
//! `img2pdf` refuses (or keeps as a soft mask) an alpha channel, and OCR of a
//! transparent page sees black where a viewer shows white. A PNG, WebP, GIF,
//! BMP or single-page TIFF whose pixels are not all opaque is therefore
//! decoded, laid onto white and written as an RGB PNG. Everything else (JPEG,
//! opaque images, multi-page TIFF, files the decoder does not read) goes to
//! `img2pdf` as it is.

use image::{DynamicImage, ImageFormat, ImageReader, RgbImage};
use std::io::BufReader;
use std::path::{Path, PathBuf};

/// Extensions whose formats may carry an alpha channel.
const MAY_HAVE_ALPHA: &[&str] = &["png", "webp", "gif", "bmp", "tif", "tiff"];

/// The flattened copy of `input` (next to `out_dir`'s other files, named
/// `flat.png`), or `None` when the image needs none.
pub fn onto_white(input: &Path, ext: &str, out_dir: &Path) -> Option<PathBuf> {
    if !MAY_HAVE_ALPHA.contains(&ext) {
        return None;
    }
    let reader = ImageReader::new(BufReader::new(std::fs::File::open(input).ok()?)).with_guessed_format().ok()?;
    if reader.format() == Some(ImageFormat::Tiff) && tiff_pages(input) != Some(1) {
        return None;
    }
    let img = reader.decode().ok()?;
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
    let rgba = img.to_rgba8();
    if rgba.pixels().all(|p| p[3] == u8::MAX) {
        return None;
    }
    let mut out = RgbImage::new(rgba.width(), rgba.height());
    for (o, p) in out.pixels_mut().zip(rgba.pixels()) {
        let a = p[3] as u32;
        for c in 0..3 {
            o[c] = ((p[c] as u32 * a + 255 * (255 - a) + 127) / 255) as u8;
        }
    }
    Some(out)
}

/// Pages of a TIFF; `None` when it cannot be read.
fn tiff_pages(input: &Path) -> Option<usize> {
    let mut d = tiff::decoder::Decoder::new(BufReader::new(std::fs::File::open(input).ok()?)).ok()?;
    let mut n = 1;
    while d.more_images() {
        d.next_image().ok()?;
        n += 1;
    }
    Some(n)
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
}
