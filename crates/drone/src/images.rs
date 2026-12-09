//! Images of a rendition as dms takes them: each image gets a name
//! `img-001.<ext>` in the order it first appears in `md`, and every
//! reference becomes `images/<name>/<name>` (relative to the document's
//! `text.md`, as the module dms lays out its nodes). Images `md` never mentions are left out.

/// One image ready for upload.
#[derive(Debug, Clone, PartialEq)]
pub struct NamedImage {
    pub name: String,
    pub media_type: &'static str,
    pub bytes: Vec<u8>,
}

fn media_type(name: &str, bytes: &[u8]) -> Option<(&'static str, &'static str)> {
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        return Some(("image/png", "png"));
    }
    if bytes.starts_with(&[0xFF, 0xD8, 0xFF]) {
        return Some(("image/jpeg", "jpg"));
    }
    if bytes.starts_with(b"GIF8") {
        return Some(("image/gif", "gif"));
    }
    if bytes.len() >= 12 && &bytes[..4] == b"RIFF" && &bytes[8..12] == b"WEBP" {
        return Some(("image/webp", "webp"));
    }
    // No SVG: it can carry scripts, and dms shows images as they are.
    let _ = name;
    None
}

/// Positions of the targets of Markdown images `![alt](target)` and of
/// `<img src="target">`, in order: (start, end) byte ranges of `target`.
fn targets(md: &str) -> Vec<(usize, usize)> {
    let mut out = Vec::new();
    let b = md.as_bytes();
    let mut i = 0;
    while i + 1 < b.len() {
        if b[i] == b'!' && b[i + 1] == b'[' {
            // find "](" after the alt text (no nesting)
            if let Some(close) = md[i + 2..].find("](") {
                let start = i + 2 + close + 2;
                if let Some(end_rel) = md[start..].find(')') {
                    let mut end = start + end_rel;
                    // drop an optional title: ![a](path "title")
                    if let Some(sp) = md[start..end].find(' ') {
                        end = start + sp;
                    }
                    out.push((start, end));
                    i = start + end_rel + 1;
                    continue;
                }
            }
        }
        // Compare bytes: `i` may sit inside a multi-byte character.
        if b[i..].starts_with(b"<img") {
            if let Some(src) = md[i..].find("src=\"") {
                let start = i + src + 5;
                if let Some(end_rel) = md[start..].find('"') {
                    out.push((start, start + end_rel));
                    i = start + end_rel + 1;
                    continue;
                }
            }
        }
        i += 1;
    }
    out
}

/// Whether an image target lies outside the document (`http:` or `https:`):
/// nothing is uploaded for it, and it stays.
pub fn is_remote(target: &str) -> bool {
    let t = target.trim_start().to_ascii_lowercase();
    t.starts_with("http://") || t.starts_with("https://")
}

/// Whether a target is one [`rename`] wrote (an image that goes along).
pub fn is_sent(target: &str) -> bool {
    target.starts_with("images/img-")
}

/// Removes every image whose target `keep` refuses: the whole `![alt](…)`
/// or `<img …>`, so `md` names no file that does not go along.
pub fn drop_images(md: &str, keep: impl Fn(&str) -> bool) -> String {
    let mut out = String::with_capacity(md.len());
    let mut last = 0;
    for (s, e) in targets(md) {
        if s < last || keep(&md[s..e]) {
            continue;
        }
        let markdown = md[..s].ends_with("](");
        let (open, close) = if markdown { ("![", ')') } else { ("<img", '>') };
        let (Some(start), Some(end)) = (md[last..s].rfind(open).map(|b| last + b), md[e..].find(close).map(|c| e + c + 1)) else { continue };
        out.push_str(&md[last..start]);
        last = end;
    }
    out.push_str(&md[last..]);
    out
}

/// At most this many images per document (the core allows 100 open uploads
/// per account); further references are removed from `md`.
pub const MAX_IMAGES: usize = 50;

/// Index of the `)` that closes a link target, counting nested parentheses.
fn closing_paren(s: &str) -> Option<usize> {
    let mut depth = 0usize;
    for (i, c) in s.char_indices() {
        match c {
            '(' => depth += 1,
            ')' if depth == 0 => return Some(i),
            ')' => depth -= 1,
            '\n' => return None,
            _ => {}
        }
    }
    None
}

/// Removes links and images whose target is a `data:` or `javascript:` URI
/// (dms refuses inline images; scripts have no place in `md`). The text of
/// a link stays, an image disappears.
pub fn strip_unsafe_links(md: &str) -> String {
    let mut out = String::with_capacity(md.len());
    let mut rest = md;
    while let Some(p) = rest.find("](") {
        let tstart = p + 2;
        let target = rest[tstart..].trim_start().to_ascii_lowercase();
        let unsafe_target = target.starts_with("data:") || target.starts_with("javascript:") || target.starts_with("vbscript:");
        let close = closing_paren(&rest[tstart..]).map(|c| tstart + c);
        let open = rest[..p].rfind('[');
        match (unsafe_target, close, open) {
            (true, Some(close), Some(open)) => {
                let is_image = open > 0 && rest.as_bytes()[open - 1] == b'!';
                let text = &rest[open + 1..p];
                out.push_str(&rest[..if is_image { open - 1 } else { open }]);
                if !is_image {
                    out.push_str(text);
                }
                rest = &rest[close + 1..];
            }
            _ => {
                out.push_str(&rest[..tstart]);
                rest = &rest[tstart..];
            }
        }
    }
    out.push_str(rest);
    out
}

/// Renames the images and rewrites `md`. `images` holds (path as `md` refers
/// to it, bytes). References to unknown paths stay as they are here (the
/// caller drops them with [`drop_images`]); `data:` URIs are never produced
/// (the workers export images as files).
pub fn rename(md: &str, images: &[(String, Vec<u8>)]) -> (String, Vec<NamedImage>) {
    let mut named: Vec<(String, NamedImage)> = Vec::new();
    let mut out = String::with_capacity(md.len());
    let mut last = 0;
    for (s, e) in targets(md) {
        let target = &md[s..e];
        let decoded = target.replace("%20", " ");
        let found = images.iter().find(|(p, _)| p == target || *p == decoded);
        let Some((path, bytes)) = found else { continue };
        let name = match named.iter().find(|(p, _)| p == path) {
            Some((_, n)) => n.name.clone(),
            None if named.len() >= MAX_IMAGES => {
                // Over the limit: drop the whole image construct `![alt](…)`.
                if let Some(bang) = md[last..s].rfind("![") {
                    out.push_str(&md[last..last + bang]);
                    last = md[e..].find(')').map(|c| e + c + 1).unwrap_or(e);
                }
                continue;
            }
            None => {
                let Some((mt, ext)) = media_type(path, bytes) else { continue };
                let n = NamedImage { name: format!("img-{:03}.{ext}", named.len() + 1), media_type: mt, bytes: bytes.clone() };
                let name = n.name.clone();
                named.push((path.clone(), n));
                name
            }
        };
        out.push_str(&md[last..s]);
        out.push_str(&format!("images/{name}/{name}"));
        last = e;
    }
    out.push_str(&md[last..]);
    (out, named.into_iter().map(|(_, n)| n).collect())
}

/// The factor between an image input and the pictures docling exports of
/// it. Set from a test run of the tool image (see the manifest's tested
/// version): docling never repeated the original, and its one cut-out kept
/// the original's resolution, so 1.0. The rule stays as a guard.
pub const DOCLING_IMAGE_SCALE: f64 = 1.0;

/// Most pages of a TIFF looked at.
const MAX_TIFF_PAGES: usize = 10_000;

/// Width and height of a JPEG from its frame header (SOF), without decoding.
fn jpeg_dimensions(b: &[u8]) -> Option<(u32, u32)> {
    if !b.starts_with(&[0xFF, 0xD8]) {
        return None;
    }
    let mut i = 2;
    while i + 4 <= b.len() {
        if b[i] != 0xFF {
            return None;
        }
        let m = b[i + 1];
        // fill bytes, and markers without a length
        if m == 0xFF {
            i += 1;
            continue;
        }
        if m == 0x01 || (0xD0..=0xD8).contains(&m) {
            i += 2;
            continue;
        }
        if m == 0xD9 || m == 0xDA {
            return None;
        }
        let len = u16::from_be_bytes([b[i + 2], b[i + 3]]) as usize;
        if len < 2 {
            return None;
        }
        if (0xC0..=0xCF).contains(&m) && ![0xC4, 0xC8, 0xCC].contains(&m) {
            let f = b.get(i + 4..i + 9)?;
            let (h, w) = (u16::from_be_bytes([f[1], f[2]]) as u32, u16::from_be_bytes([f[3], f[4]]) as u32);
            return (w > 0 && h > 0).then_some((w, h));
        }
        i += 2 + len;
    }
    None
}

/// Width and height of an image from its header: a JPEG from its frame
/// header, PNG, GIF, WebP, BMP and TIFF through the decoder's header.
pub fn dimensions(bytes: &[u8]) -> Option<(u32, u32)> {
    if bytes.starts_with(&[0xFF, 0xD8]) {
        return jpeg_dimensions(bytes);
    }
    image::ImageReader::new(std::io::Cursor::new(bytes)).with_guessed_format().ok()?.into_dimensions().ok().filter(|(w, h)| *w > 0 && *h > 0)
}

fn tiff_decoder(path: &std::path::Path) -> Option<tiff::decoder::Decoder<std::io::BufReader<std::fs::File>>> {
    tiff::decoder::Decoder::new(std::io::BufReader::new(std::fs::File::open(path).ok()?)).ok()
}

/// Pixel sizes of each page of a TIFF; `None` when it cannot be read.
fn tiff_page_dimensions(path: &std::path::Path) -> Option<Vec<(u32, u32)>> {
    let mut d = tiff_decoder(path)?;
    let mut out = Vec::new();
    loop {
        out.push(d.dimensions().ok()?);
        if !d.more_images() || out.len() >= MAX_TIFF_PAGES {
            return Some(out);
        }
        d.next_image().ok()?;
    }
}

/// Pages of a TIFF; `None` when they cannot be counted.
pub fn tiff_pages(path: &std::path::Path) -> Option<u32> {
    tiff_page_dimensions(path).map(|p| p.len() as u32)
}

/// Pixel sizes of the pages of an image file: each page of a TIFF, the one
/// page of any other type; `None` when they cannot be read.
pub fn page_dimensions(path: &std::path::Path, ext: &str) -> Option<Vec<(u32, u32)>> {
    if ext == "tif" || ext == "tiff" {
        return tiff_page_dimensions(path);
    }
    // A JPEG's frame header may stand behind large metadata: 16 MiB at most.
    let mut head = Vec::new();
    std::io::Read::read_to_end(&mut std::io::Read::take(std::fs::File::open(path).ok()?, 16 << 20), &mut head).ok()?;
    if head.starts_with(&[0xFF, 0xD8]) {
        return jpeg_dimensions(&head).map(|d| vec![d]);
    }
    let d = image::ImageReader::open(path).ok()?.with_guessed_format().ok()?.into_dimensions().ok()?;
    Some(vec![d])
}

/// Whether an image of `img` pixels only repeats a page of `page` pixels
/// that a tool rendered at `scale`: the aspect ratio within 2 %, both sides
/// at least 90 % of the page's times the factor.
pub fn repeats_page(img: (u32, u32), page: (u32, u32), scale: f64) -> bool {
    let (w, h, pw, ph) = (img.0 as f64, img.1 as f64, page.0 as f64, page.1 as f64);
    if w == 0.0 || h == 0.0 || pw == 0.0 || ph == 0.0 {
        return false;
    }
    ((w / h) / (pw / ph) - 1.0).abs() <= 0.02 && w >= 0.9 * pw * scale && h >= 0.9 * ph * scale
}

/// Takes out of `images` every image that only repeats a page of the
/// original (`pages`, see [`repeats_page`]); gives back their paths.
pub fn drop_repeats(images: &mut Vec<(String, Vec<u8>)>, pages: &[(u32, u32)], scale: f64) -> Vec<String> {
    let mut gone = Vec::new();
    images.retain(|(p, b)| {
        let repeat = dimensions(b).is_some_and(|d| pages.iter().any(|pg| repeats_page(d, *pg, scale)));
        if repeat {
            gone.push(p.clone());
        }
        !repeat
    });
    gone
}

/// Whether a target in `md` names one of `paths` (as written, or with `%20`).
pub fn names_one_of(target: &str, paths: &[String]) -> bool {
    let decoded = target.replace("%20", " ");
    paths.iter().any(|p| p == target || *p == decoded)
}

#[cfg(test)]
mod tests {
    use super::*;

    const PNG: &[u8] = b"\x89PNG\r\n\x1a\nrest";
    const JPG: &[u8] = &[0xFF, 0xD8, 0xFF, 0xE0, 1, 2];

    #[test]
    fn renames_in_order_of_appearance_and_rewrites_links() {
        let md = "# T\n\n![Bild](in_artifacts/image_000001_b.jpg)\n\ntext ![x](in_artifacts/image_000000_a.png \"t\")\n\n![again](in_artifacts/image_000001_b.jpg)";
        let imgs = vec![("in_artifacts/image_000000_a.png".to_string(), PNG.to_vec()), ("in_artifacts/image_000001_b.jpg".to_string(), JPG.to_vec())];
        let (out, named) = rename(md, &imgs);
        assert_eq!(named.len(), 2);
        assert_eq!((named[0].name.as_str(), named[0].media_type), ("img-001.jpg", "image/jpeg"));
        assert_eq!((named[1].name.as_str(), named[1].media_type), ("img-002.png", "image/png"));
        assert!(out.contains("![Bild](images/img-001.jpg/img-001.jpg)"));
        assert!(out.contains("![x](images/img-002.png/img-002.png \"t\")"));
        assert!(out.contains("![again](images/img-001.jpg/img-001.jpg)"));
        assert!(!out.contains("artifacts"));
    }

    #[test]
    fn unsafe_links_are_removed() {
        let md = "a ![x](data:image/png;base64,AAA) b [klick](javascript:alert(1)) c [ok](https://e.org)";
        assert_eq!(strip_unsafe_links(md), "a  b klick c [ok](https://e.org)");
    }

    #[test]
    fn images_over_the_limit_are_dropped() {
        let mut md = String::new();
        let mut imgs = Vec::new();
        for i in 0..(MAX_IMAGES + 3) {
            md.push_str(&format!("![i{i}](p{i}.png) "));
            imgs.push((format!("p{i}.png"), PNG.to_vec()));
        }
        let (out, named) = rename(&md, &imgs);
        assert_eq!(named.len(), MAX_IMAGES);
        assert!(!out.contains("p51.png") && !out.contains("![i52]"));
        assert!(out.contains(&format!("images/img-0{MAX_IMAGES}.png")));
    }

    #[test]
    fn non_ascii_text_around_images() {
        let md = "Prüfung für Gebühren äöü ß — ![Bild ä](a.png) Straße <img src=\"a.png\"> Ende ✓";
        let (out, named) = rename(md, &[("a.png".into(), PNG.to_vec())]);
        assert_eq!(named.len(), 1);
        assert!(out.contains("![Bild ä](images/img-001.png/img-001.png)") && out.contains("Ende ✓"));
        assert_eq!(strip_unsafe_links("ä [x](javascript:ä) ö"), "ä x ö");
    }

    #[test]
    fn html_img_and_unknown_targets() {
        let md = "<img src=\"a.png\"> and ![n](https://example.org/x.png)";
        let (out, named) = rename(md, &[("a.png".into(), PNG.to_vec())]);
        assert_eq!(out, "<img src=\"images/img-001.png/img-001.png\"> and ![n](https://example.org/x.png)");
        assert_eq!(named.len(), 1);
    }

    #[test]
    fn unreferenced_and_unknown_type_images_are_dropped() {
        let md = "![a](a.bin)";
        let (out, named) = rename(md, &[("a.bin".into(), b"\0\0".to_vec()), ("b.png".into(), PNG.to_vec())]);
        assert_eq!(out, md);
        assert!(named.is_empty());
    }

    #[test]
    fn images_not_sent_are_dropped_whole() {
        let md = "a ![x](in_artifacts/image_0.png \"t\") b <img src=\"pic.png\" alt=\"y\"> c ![r](https://example.org/r.png) d ![k](images/img-001.png/img-001.png)";
        let out = drop_images(md, |t| is_sent(t) || is_remote(t));
        assert_eq!(out, "a  b  c ![r](https://example.org/r.png) d ![k](images/img-001.png/img-001.png)");
        assert_eq!(drop_images("plain [link](x.png)", |_| false), "plain [link](x.png)");
    }
}
