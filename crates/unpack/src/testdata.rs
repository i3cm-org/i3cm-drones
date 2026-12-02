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
