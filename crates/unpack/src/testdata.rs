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
    let files: Vec<(&str, &[u8], u32)> = files.iter().map(|(n, d)| (*n, *d, 0)).collect();
    sevenz_with_attributes(&files, solid)
}

/// Unix mode bits in 7z attributes (as p7zip stores them): flag 0x8000
/// and the mode in the high word.
pub const fn sevenz_unix_mode(mode: u32) -> u32 {
    0x8000 | (mode << 16)
}

/// Like [`sevenz_of`], with Windows attributes for entries (0: none).
pub fn sevenz_with_attributes(files: &[(&str, &[u8], u32)], solid: bool) -> Vec<u8> {
    use sevenz_rust2::{ArchiveEntry, ArchiveWriter, SourceReader};
    let entry = |n: &str, attributes: u32| {
        let mut e = if let Some(dir) = n.strip_suffix('/') { ArchiveEntry::new_directory(dir) } else { ArchiveEntry::new_file(n) };
        if attributes != 0 {
            e.has_windows_attributes = true;
            e.windows_attributes = attributes;
        }
        e
    };
    let mut w = ArchiveWriter::new(std::io::Cursor::new(Vec::new())).unwrap();
    let (dirs, data): (Vec<_>, Vec<_>) = files.iter().copied().partition(|f: &(&str, &[u8], u32)| f.0.ends_with('/'));
    for (n, _, a) in dirs {
        w.push_archive_entry::<&[u8]>(entry(n, a), None).unwrap();
    }
    if solid {
        let entries = data.iter().map(|&(n, _, a)| entry(n, a)).collect();
        let readers = data.iter().map(|&(_, d, _)| SourceReader::new(d)).collect();
        w.push_archive_entries(entries, readers).unwrap();
    } else {
        for (n, d, a) in data {
            w.push_archive_entry(entry(n, a), Some(d)).unwrap();
        }
    }
    w.finish().unwrap().into_inner()
}

/// A 7z number: the first byte says in its high bits how many bytes follow.
fn sevenz_num(v: u64) -> Vec<u8> {
    for n in 0..8u32 {
        if v < 1u64 << (8 * n + 7 - n) {
            let mut b = vec![(0xff00u32 >> n) as u8 | (v >> (8 * n)) as u8];
            b.extend(&v.to_le_bytes()[..n as usize]);
            return b;
        }
    }
    let mut b = vec![0xff];
    b.extend(v.to_le_bytes());
    b
}

/// A 7z coder: its method id and properties, one stream in and out.
fn sevenz_coder(id: &[u8], props: &[u8]) -> Vec<u8> {
    let mut c = vec![id.len() as u8 | if props.is_empty() { 0 } else { 0x20 }];
    c.extend(id);
    if !props.is_empty() {
        c.extend(sevenz_num(props.len() as u64));
        c.extend(props);
    }
    c
}

/// 7-Zip's AES-256 coder (method 06 F1 07 01, 2^19 rounds, an 8-byte IV).
fn sevenz_aes() -> Vec<u8> {
    sevenz_coder(&[0x06, 0xf1, 0x07, 0x01], &[0x53, 0x07, 1, 2, 3, 4, 5, 6, 7, 8])
}

/// An LZMA2 coder with a dictionary of 2^`log2` bytes (12 to 31).
fn sevenz_lzma2(log2: u32) -> Vec<u8> {
    sevenz_coder(&[0x21], &[((log2 - 12) * 2) as u8])
}

/// One block (folder) of a hand-made 7z: its coders as they stand in the
/// header (count, coders, bind pairs), its packed bytes, and the unpacked
/// size of each coder's output.
pub struct SevenzBlock {
    coders: Vec<u8>,
    packed: Vec<u8>,
    unpacked: Vec<u64>,
}

impl SevenzBlock {
    /// A block of one coder.
    fn one(coder: Vec<u8>, packed: &[u8], unpacked: u64) -> SevenzBlock {
        let mut coders = vec![1];
        coders.extend(coder);
        SevenzBlock { coders, packed: packed.to_vec(), unpacked: vec![unpacked] }
    }
}

/// The streams info of `blocks`, one packed stream each.
fn sevenz_streams(blocks: &[SevenzBlock], substreams: bool) -> Vec<u8> {
    let mut h = vec![0x06, 0x00]; // pack info, at the start
    h.extend(sevenz_num(blocks.len() as u64));
    h.push(0x09);
    for b in blocks {
        h.extend(sevenz_num(b.packed.len() as u64));
    }
    h.push(0x00);
    h.extend([0x07, 0x0b]); // unpack info, the blocks inline
    h.extend(sevenz_num(blocks.len() as u64));
    h.push(0x00);
    for b in blocks {
        h.extend(&b.coders);
    }
    h.push(0x0c);
    for b in blocks {
        for u in &b.unpacked {
            h.extend(sevenz_num(*u));
        }
    }
    h.push(0x00);
    if substreams {
        h.extend([0x08, 0x00]); // one file in each block
    }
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

/// A hand-made 7z with its header in clear: one file in each block.
pub fn sevenz_blocks(blocks: &[SevenzBlock], names: &[&str]) -> Vec<u8> {
    assert_eq!(blocks.len(), names.len());
    let mut h = vec![0x01, 0x04]; // header, main streams info
    h.extend(sevenz_streams(blocks, true));
    h.push(0x05); // files info
    h.extend(sevenz_num(names.len() as u64));
    let utf16: Vec<u8> = names.iter().flat_map(|n| utf16z(n)).collect();
    h.push(0x11); // their names, inline
    h.extend(sevenz_num(utf16.len() as u64 + 1));
    h.push(0x00);
    h.extend(utf16);
    h.extend([0x00, 0x00]);
    let packed: Vec<u8> = blocks.iter().flat_map(|b| b.packed.clone()).collect();
    sevenz_file(&packed, &h)
}

/// A block whose content is encrypted (the 16 bytes of cipher text are
/// made up; nothing is ever decrypted): AES alone, or, as `7z a -p`
/// writes it, LZMA2 (the block's output) fed by AES through a bind pair.
pub fn sevenz_aes_block(with_lzma2: bool) -> SevenzBlock {
    let packed = [0x5au8; 16];
    if !with_lzma2 {
        return SevenzBlock::one(sevenz_aes(), &packed, 6);
    }
    let mut coders = vec![2];
    coders.extend(sevenz_lzma2(20));
    coders.extend(sevenz_aes());
    coders.extend([0x00, 0x01]); // bind pair: LZMA2's input is AES's output
    SevenzBlock { coders, packed: packed.to_vec(), unpacked: vec![6, 16] }
}

/// A stored block (copy) of `data`.
pub fn sevenz_copy_block(data: &[u8]) -> SevenzBlock {
    SevenzBlock::one(sevenz_coder(&[0x00], &[]), data, data.len() as u64)
}

/// An LZMA2 block with a dictionary of 2^`log2` bytes that declares
/// `unpacked` bytes and holds `data` as one uncompressed chunk (a valid
/// stream when `unpacked` is its length).
pub fn sevenz_lzma2_block(log2: u32, data: &[u8], unpacked: u64) -> SevenzBlock {
    assert!(!data.is_empty() && data.len() <= 0x10000);
    let n = (data.len() - 1) as u16;
    let mut packed = vec![0x01]; // uncompressed chunk, dictionary reset
    packed.extend(n.to_be_bytes());
    packed.extend(data);
    packed.push(0x00); // end of the stream
    SevenzBlock::one(sevenz_lzma2(log2), &packed, unpacked)
}

/// A 7z with its header in clear and one file, `secret.txt` (6 bytes),
/// whose content is encrypted: what `7z a -p -mhe=off` writes for a
/// stored file, cut down to the structure.
pub fn sevenz_content_encrypted() -> Vec<u8> {
    sevenz_blocks(&[sevenz_aes_block(false)], &["secret.txt"])
}

/// A 7z whose header is encrypted (`7z a -p -mhe=on`): the start header
/// points to an encoded header whose only coder is AES.
pub fn sevenz_header_encrypted() -> Vec<u8> {
    let block = SevenzBlock::one(sevenz_aes(), &[0xa5; 32], 30);
    let mut h = vec![0x17]; // encoded header
    h.extend(sevenz_streams(std::slice::from_ref(&block), true));
    sevenz_file(&block.packed, &h)
}
