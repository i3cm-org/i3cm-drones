//! Media types of entries, by name and by their first bytes.

/// The media type for a file name's extension, if it is a known one.
pub fn by_name(name: &str) -> Option<&'static str> {
    let file = crate::paths::last(name);
    if file.eq_ignore_ascii_case("winmail.dat") {
        return Some("application/vnd.ms-tnef");
    }
    let lower = file.to_ascii_lowercase();
    if lower.ends_with(".tar.gz") {
        return Some("application/x-compressed-tar");
    }
    let ext = lower.rsplit_once('.')?.1;
    Some(match ext {
        "pdf" => "application/pdf",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "tif" | "tiff" => "image/tiff",
        "webp" => "image/webp",
        "bmp" => "image/bmp",
        "txt" | "log" => "text/plain",
        "md" => "text/markdown",
        "htm" | "html" => "text/html",
        "csv" => "text/csv",
        "xml" => "application/xml",
        "json" => "application/json",
        "eml" => "message/rfc822",
        "msg" => "application/vnd.ms-outlook",
        "ics" => "text/calendar",
        "vcf" => "text/vcard",
        "rtf" => "application/rtf",
        "doc" => "application/msword",
        "xls" => "application/vnd.ms-excel",
        "ppt" => "application/vnd.ms-powerpoint",
        "docx" => "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        "xlsx" => "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        "pptx" => "application/vnd.openxmlformats-officedocument.presentationml.presentation",
        "odt" => "application/vnd.oasis.opendocument.text",
        "ods" => "application/vnd.oasis.opendocument.spreadsheet",
        "odp" => "application/vnd.oasis.opendocument.presentation",
        "epub" => "application/epub+zip",
        "zip" => "application/zip",
        "tar" => "application/x-tar",
        "tgz" => "application/x-compressed-tar",
        "gz" => "application/gzip",
        "7z" => "application/x-7z-compressed",
        "rar" => "application/vnd.rar",
        "tnef" => "application/vnd.ms-tnef",
        "mp3" => "audio/mpeg",
        "wav" => "audio/wav",
        "m4a" => "audio/mp4",
        "mp4" => "video/mp4",
        "mov" => "video/quicktime",
        _ => return None,
    })
}

/// The media type from the first bytes, if they are a known signature.
pub fn by_content(head: &[u8]) -> Option<&'static str> {
    let starts = |sig: &[u8]| head.starts_with(sig);
    Some(if starts(b"%PDF-") {
        "application/pdf"
    } else if starts(b"\x89PNG\r\n\x1a\n") {
        "image/png"
    } else if starts(b"\xff\xd8\xff") {
        "image/jpeg"
    } else if starts(b"GIF87a") || starts(b"GIF89a") {
        "image/gif"
    } else if starts(b"II*\0") || starts(b"MM\0*") {
        "image/tiff"
    } else if head.len() >= 12 && starts(b"RIFF") && &head[8..12] == b"WEBP" {
        "image/webp"
    } else if starts(b"PK\x03\x04") || starts(b"PK\x05\x06") {
        "application/zip"
    } else if starts(b"\x1f\x8b") {
        "application/gzip"
    } else if starts(b"7z\xbc\xaf\x27\x1c") {
        "application/x-7z-compressed"
    } else if starts(b"Rar!\x1a\x07") {
        "application/vnd.rar"
    } else if starts(&crate::tnef::SIGNATURE.to_le_bytes()) {
        "application/vnd.ms-tnef"
    } else if starts(b"{\\rtf") {
        "application/rtf"
    } else if head.len() > 262 && &head[257..262] == b"ustar" {
        "application/x-tar"
    } else {
        return None;
    })
}

/// A part's media type: a given one (TNEF's MIME tag) if usable, else by
/// name, else by content, else `application/octet-stream`. A name that
/// says one thing and content that says a container is believed for the
/// content only when the name says nothing.
pub fn media_type(given: Option<&str>, name: &str, head: &[u8]) -> String {
    if let Some(g) = given.map(|g| g.split(';').next().unwrap_or("").trim().to_ascii_lowercase()) {
        if g.contains('/') && g != "application/octet-stream" && g.chars().all(|c| c.is_ascii_graphic()) {
            return g;
        }
    }
    by_name(name).or_else(|| by_content(head)).unwrap_or("application/octet-stream").to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_and_content() {
        assert_eq!(by_name("a/B.PDF"), Some("application/pdf"));
        assert_eq!(by_name("x/winmail.dat"), Some("application/vnd.ms-tnef"));
        assert_eq!(by_name("a.tar.gz"), Some("application/x-compressed-tar"));
        assert_eq!(by_name("noext"), None);
        assert_eq!(by_content(b"%PDF-1.7"), Some("application/pdf"));
        assert_eq!(by_content(&[0x78, 0x9f, 0x3e, 0x22, 0, 0]), Some("application/vnd.ms-tnef"));
        let mut tar = vec![0u8; 512];
        tar[257..262].copy_from_slice(b"ustar");
        assert_eq!(by_content(&tar), Some("application/x-tar"));
        assert_eq!(media_type(Some("Application/PDF; name=x"), "a.bin", b""), "application/pdf");
        assert_eq!(media_type(Some("application/octet-stream"), "a.bin", b"\x89PNG\r\n\x1a\n"), "image/png");
        assert_eq!(media_type(None, "a.bin", b"??"), "application/octet-stream");
        assert_eq!(media_type(Some("bad type"), "r.docx", b""), "application/vnd.openxmlformats-officedocument.wordprocessingml.document");
    }
}
