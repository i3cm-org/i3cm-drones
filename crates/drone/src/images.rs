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
    if name.to_ascii_lowercase().ends_with(".svg") {
        return Some(("image/svg+xml", "svg"));
    }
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
        if md[i..].starts_with("<img") {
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

/// Renames the images and rewrites `md`. `images` holds (path as `md` refers
/// to it, bytes). References to unknown paths stay as they are; `data:` URIs
/// are never produced (the workers export images as files).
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
}
