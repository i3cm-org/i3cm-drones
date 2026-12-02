//! Compressed RTF (`PR_RTF_COMPRESSED`, LZFu), as in [MS-OXRTFCP].

const PREBUF: &[u8] = b"{\\rtf1\\ansi\\mac\\deff0\\deftab720{\\fonttbl;}{\\f0\\fnil \\froman \\fswiss \\fmodern \\fscript \\fdecor MS Sans SerifSymbolArialTimes New RomanCourier{\\colortbl\\red0\\green0\\blue0\r\n\\par \\pard\\plain\\f0\\fs20\\b\\i\\u\\tab\\tx";
const COMPRESSED: u32 = 0x7546_5a4c; // "LZFu"
const UNCOMPRESSED: u32 = 0x414c_454d; // "MELA"

#[derive(Debug, PartialEq)]
pub enum Error {
    Short,
    Magic(u32),
    TooLarge,
}

fn u32le(b: &[u8], at: usize) -> Option<u32> {
    b.get(at..at + 4).map(|s| u32::from_le_bytes([s[0], s[1], s[2], s[3]]))
}

/// Decompresses at most `max` bytes of RTF.
pub fn decompress(data: &[u8], max: usize) -> Result<Vec<u8>, Error> {
    let comp_size = u32le(data, 0).ok_or(Error::Short)? as usize;
    let raw_size = u32le(data, 4).ok_or(Error::Short)? as usize;
    let magic = u32le(data, 8).ok_or(Error::Short)?;
    let end = data.len().min(comp_size.saturating_add(4));
    match magic {
        UNCOMPRESSED => {
            let body = data.get(16..end).ok_or(Error::Short)?;
            let n = body.len().min(raw_size);
            if n > max {
                return Err(Error::TooLarge);
            }
            Ok(body[..n].to_vec())
        }
        COMPRESSED => {
            let mut dict = [0u8; 4096];
            dict[..PREBUF.len()].copy_from_slice(PREBUF);
            let mut w = PREBUF.len();
            let mut out = Vec::with_capacity(raw_size.min(max).min(1 << 20));
            let mut pos = 16;
            'outer: while pos < end {
                let ctrl = data[pos];
                pos += 1;
                for bit in 0..8 {
                    if pos >= end {
                        break 'outer;
                    }
                    if ctrl & (1 << bit) == 0 {
                        let b = data[pos];
                        pos += 1;
                        out.push(b);
                        dict[w] = b;
                        w = (w + 1) % 4096;
                    } else {
                        if pos + 1 >= end {
                            break 'outer;
                        }
                        let v = u16::from_be_bytes([data[pos], data[pos + 1]]);
                        pos += 2;
                        let off = (v >> 4) as usize;
                        let len = (v & 0xf) as usize + 2;
                        if off == w {
                            break 'outer;
                        }
                        for k in 0..len {
                            let b = dict[(off + k) % 4096];
                            out.push(b);
                            dict[w] = b;
                            w = (w + 1) % 4096;
                        }
                    }
                    if out.len() > max {
                        return Err(Error::TooLarge);
                    }
                }
            }
            out.truncate(raw_size);
            Ok(out)
        }
        m => Err(Error::Magic(m)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prebuffer_is_207_bytes() {
        assert_eq!(PREBUF.len(), 207);
    }

    /// [MS-OXRTFCP] 4.1, example 1.
    #[test]
    fn spec_example_compressed() {
        let c: &[u8] = &[
            0x2d, 0x00, 0x00, 0x00, 0x2b, 0x00, 0x00, 0x00, 0x4c, 0x5a, 0x46, 0x75, 0xf1, 0xc5, 0xc7, 0xa7, 0x03, 0x00, 0x0a, 0x00, 0x72, 0x63, 0x70, 0x67, 0x31, 0x32, 0x35, 0x42, 0x32, 0x0a, 0xf3, 0x20, 0x68, 0x65, 0x6c, 0x09, 0x00, 0x20, 0x62, 0x77, 0x05, 0xb0, 0x6c, 0x64, 0x7d, 0x0a, 0x80, 0x0f, 0xa0,
        ];
        let out = decompress(c, 1 << 20).unwrap();
        assert_eq!(String::from_utf8(out).unwrap(), "{\\rtf1\\ansi\\ansicpg1252\\pard hello world}\r\n");
    }

    #[test]
    fn uncompressed_and_errors() {
        let mut c = vec![];
        let body = b"{\\rtf1 hi}";
        c.extend_from_slice(&((body.len() + 12) as u32).to_le_bytes());
        c.extend_from_slice(&(body.len() as u32).to_le_bytes());
        c.extend_from_slice(&UNCOMPRESSED.to_le_bytes());
        c.extend_from_slice(&0u32.to_le_bytes());
        c.extend_from_slice(body);
        assert_eq!(decompress(&c, 100).unwrap(), body);
        assert_eq!(decompress(&c, 3), Err(Error::TooLarge));
        assert_eq!(decompress(&c[..6], 100), Err(Error::Short));
        c[8] = 0;
        assert!(matches!(decompress(&c, 100), Err(Error::Magic(_))));
    }

    #[test]
    fn a_reference_run_is_bounded() {
        // Only references (all control bits set), never reaching the end mark.
        let mut c = vec![0u8; 16];
        c[0..4].copy_from_slice(&(100_000u32).to_le_bytes());
        c[4..8].copy_from_slice(&(u32::MAX).to_le_bytes());
        c[8..12].copy_from_slice(&COMPRESSED.to_le_bytes());
        let group: Vec<u8> = std::iter::once(0xff).chain([0x00, 0x0f].repeat(8)).collect();
        c.extend(group.repeat(10_000));
        assert_eq!(decompress(&c, 1000), Err(Error::TooLarge));
    }
}
