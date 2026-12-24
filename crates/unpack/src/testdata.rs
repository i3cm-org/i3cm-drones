//! TNEF streams for tests (also of the drone: feature `testdata`).

use crate::tnef::SIGNATURE;

const PR_RTF_COMPRESSED: u16 = 0x1009;
const PR_DISPLAY_NAME: u16 = 0x3001;
const PR_ATTACH_DATA: u16 = 0x3701;
const PR_ATTACH_METHOD: u16 = 0x3705;
const PR_ATTACH_LONG_FILENAME: u16 = 0x3707;
const PR_ATTACH_MIME_TAG: u16 = 0x370e;

/// Builds TNEF streams for tests.
pub struct Builder(pub Vec<u8>);

impl Default for Builder {
    fn default() -> Self {
        Self::new()
    }
}

impl Builder {
    pub fn new() -> Builder {
        let mut b = SIGNATURE.to_le_bytes().to_vec();
        b.extend_from_slice(&0x0001u16.to_le_bytes());
        Builder(b)
    }
    pub fn attr(mut self, level: u8, id: u32, data: &[u8]) -> Builder {
        self.0.push(level);
        self.0.extend_from_slice(&id.to_le_bytes());
        self.0.extend_from_slice(&(data.len() as u32).to_le_bytes());
        self.0.extend_from_slice(data);
        let sum = data.iter().fold(0u16, |a, &b| a.wrapping_add(b as u16));
        self.0.extend_from_slice(&sum.to_le_bytes());
        self
    }
}

/// A MAPI property list.
pub fn mapi(props: &[(u16, u16, &[u8])]) -> Vec<u8> {
    let mut b = (props.len() as u32).to_le_bytes().to_vec();
    for (pt, id, v) in props {
        b.extend_from_slice(&pt.to_le_bytes());
        b.extend_from_slice(&id.to_le_bytes());
        if *pt == 0x0003 {
            b.extend_from_slice(&v[..4]);
            continue;
        }
        b.extend_from_slice(&1u32.to_le_bytes());
        b.extend_from_slice(&(v.len() as u32).to_le_bytes());
        b.extend_from_slice(v);
        b.extend(std::iter::repeat_n(0u8, (4 - v.len() % 4) % 4));
    }
    b
}

pub fn utf16z(s: &str) -> Vec<u8> {
    s.encode_utf16().chain(std::iter::once(0)).flat_map(|u| u.to_le_bytes()).collect()
}

pub fn rtf_compressed_uncompressed(rtf: &[u8]) -> Vec<u8> {
    let mut c = vec![];
    c.extend_from_slice(&((rtf.len() + 12) as u32).to_le_bytes());
    c.extend_from_slice(&(rtf.len() as u32).to_le_bytes());
    c.extend_from_slice(&0x414c_454du32.to_le_bytes());
    c.extend_from_slice(&0u32.to_le_bytes());
    c.extend_from_slice(rtf);
    c
}

/// Two attachments, a message with an embedded one, and an RTF body.
pub fn sample() -> Vec<u8> {
    let inner = Builder::new().attr(1, 0x0001_8004, b"Inner\0").0;
    let mut obj = vec![0u8; 16];
    obj.extend_from_slice(&inner);
    Builder::new()
        .attr(1, 0x0006_9007, &[0xe4, 0x04, 0, 0, 0, 0, 0, 0])
        .attr(1, 0x0001_8004, b"Gr\xfc\xdfe\0")
        .attr(1, 0x0006_9003, &mapi(&[(0x0102, PR_RTF_COMPRESSED, &rtf_compressed_uncompressed(br"{\rtf1\ansi Hallo \'e4\par Welt}"))]))
        .attr(2, 0x0006_9002, &[1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0])
        .attr(2, 0x0001_8010, b"REPORT~1.PDF\0")
        .attr(2, 0x0006_800f, b"%PDF-1.4 fake")
        .attr(2, 0x0006_9005, &mapi(&[(0x001f, PR_ATTACH_LONG_FILENAME, &utf16z("Report März.pdf")), (0x001e, PR_ATTACH_MIME_TAG, b"application/pdf\0")]))
        .attr(2, 0x0006_9002, &[1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0])
        .attr(2, 0x0001_8010, b"..\\..\\evil.txt\0")
        .attr(2, 0x0006_800f, b"plain text")
        .attr(2, 0x0006_9002, &[1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0])
        .attr(2, 0x0006_9005, &mapi(&[(0x0003, PR_ATTACH_METHOD, &5u32.to_le_bytes()), (0x001e, PR_DISPLAY_NAME, b"Weitergeleitet\0"), (0x000d, PR_ATTACH_DATA, &obj)]))
        .0
}

/// A 7z of `files` (a name ending in `/` is a directory; names are taken
/// as they are, even hostile ones), LZMA2: one block per file, or all
/// files in one solid block.
pub fn sevenz_of(files: &[(&str, &[u8])], solid: bool) -> Vec<u8> {
    use sevenz_rust2::{ArchiveEntry, ArchiveWriter, SourceReader};
    let mut w = ArchiveWriter::new(std::io::Cursor::new(Vec::new())).unwrap();
    let (dirs, data): (Vec<_>, Vec<_>) = files.iter().partition(|(n, _)| n.ends_with('/'));
    for (n, _) in dirs {
        w.push_archive_entry::<&[u8]>(ArchiveEntry::new_directory(n.trim_end_matches('/')), None).unwrap();
    }
    if solid {
        let entries = data.iter().map(|(n, _)| ArchiveEntry::new_file(n)).collect();
        let readers = data.iter().map(|(_, d)| SourceReader::new(&d[..])).collect();
        w.push_archive_entries(entries, readers).unwrap();
    } else {
        for (n, d) in data {
            w.push_archive_entry(ArchiveEntry::new_file(n), Some(d)).unwrap();
        }
    }
    w.finish().unwrap().into_inner()
}

/// A 7z number (values below 0x80 only: one byte).
fn sevenz_num(v: usize) -> u8 {
    assert!(v < 0x80);
    v as u8
}

/// The streams info of one packed stream in one block whose only coder is
/// 7-Zip's AES-256 (method 06 F1 07 01, 2^19 rounds, an 8-byte IV).
fn sevenz_aes_streams(packed: usize, unpacked: usize) -> Vec<u8> {
    let mut h = vec![0x06, 0x00, 0x01, 0x09, sevenz_num(packed), 0x00]; // pack info
    h.extend([0x07, 0x0b, 0x01, 0x00]); // unpack info: one block, inline
    h.extend([0x01, 0x24, 0x06, 0xf1, 0x07, 0x01, 0x0a, 0x53, 0x07]); // one coder with 10 bytes of properties
    h.extend([1, 2, 3, 4, 5, 6, 7, 8]);
    h.extend([0x0c, sevenz_num(unpacked), 0x00]); // the block's unpacked size
    h.extend([0x08, 0x00]); // substreams info: one stream
    h.push(0x00);
    h
}

/// A 7z file around `packed` data and the `header` behind it.
fn sevenz_file(packed: &[u8], header: &[u8]) -> Vec<u8> {
    let crc = |b: &[u8]| {
        let mut c = flate2::Crc::new();
        c.update(b);
        c.sum()
    };
    let mut start = (packed.len() as u64).to_le_bytes().to_vec();
    start.extend((header.len() as u64).to_le_bytes());
    start.extend(crc(header).to_le_bytes());
    let mut f = b"7z\xbc\xaf\x27\x1c\x00\x04".to_vec();
    f.extend(crc(&start).to_le_bytes());
    f.extend(start);
    f.extend(packed);
    f.extend(header);
    f
}

/// A 7z with its header in clear and one file, `secret.txt` (6 bytes),
/// whose content is encrypted: what `7z a -p -mhe=off` writes for a
/// stored file, cut down to the structure (the 16 bytes of cipher text
/// are made up; nothing is ever decrypted).
pub fn sevenz_content_encrypted() -> Vec<u8> {
    let packed = [0x5au8; 16];
    let mut h = vec![0x01, 0x04]; // header, main streams info
    h.extend(sevenz_aes_streams(packed.len(), 6));
    let name = utf16z("secret.txt");
    h.extend([0x05, 0x01, 0x11, sevenz_num(name.len() + 1), 0x00]); // files info: one file, its name inline
    h.extend(name);
    h.extend([0x00, 0x00]);
    sevenz_file(&packed, &h)
}

/// A 7z whose header is encrypted (`7z a -p -mhe=on`): the start header
/// points to an encoded header whose only coder is AES.
pub fn sevenz_header_encrypted() -> Vec<u8> {
    let packed = [0xa5u8; 32];
    let mut h = vec![0x17]; // encoded header
    h.extend(sevenz_aes_streams(packed.len(), 30));
    sevenz_file(&packed, &h)
}
