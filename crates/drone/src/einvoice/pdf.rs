//! A minimal reader for the files embedded in a PDF (the `EmbeddedFiles`
//! name tree of the catalog and its `AF` array), enough for ZUGFeRD and
//! Factur-X: no rendering, no fonts, no encryption.
//!
//! The file is not trusted. Objects are found by scanning for `N G obj`
//! (no cross-reference table is needed, so a damaged one does no harm),
//! object streams are expanded, and every step is bounded: the nesting of
//! arrays and dictionaries, the number of objects, the bytes inflated per
//! stream and in all, the depth of the name tree, and the time.

use std::cell::Cell;
use std::collections::{HashMap, HashSet};
use std::io::Read;
use std::time::Instant;

/// The bounds of one reading.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    /// Nesting of arrays and dictionaries at most.
    pub depth: usize,
    /// Objects at most, object streams included.
    pub objects: usize,
    /// Bytes one stream inflates to at most.
    pub stream: usize,
    /// Bytes one embedded file inflates to at most (the XML limit and one
    /// byte: more is too large anyway).
    pub file: usize,
    /// Bytes all streams inflate to at most, together.
    pub total: usize,
    /// Levels of the name tree at most.
    pub tree: usize,
    /// Embedded files at most.
    pub files: usize,
    /// Elements (objects and their members) parsed at most, in the whole
    /// document.
    pub elements: usize,
    pub deadline: Instant,
}

/// Why a PDF could not be read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PdfError {
    /// A bound was reached (its name, fixed text).
    Limit(&'static str),
    /// The time ran out.
    Timeout,
    /// The document is encrypted.
    Encrypted,
}

/// A file embedded in the PDF.
#[derive(Debug)]
pub struct Embedded {
    /// Its name in the file specification (`UF`, else `F`), as given.
    pub name: String,
    /// Its bytes, decoded; or why they could not be.
    pub data: Result<Vec<u8>, FileError>,
}

/// Why an embedded file could not be decoded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FileError {
    /// A filter this reader does not know (only FlateDecode).
    Filter,
    /// The stream inflates to more than allowed.
    TooLarge,
    /// The stream is damaged.
    Damaged,
}

#[derive(Debug, Clone, PartialEq)]
enum Obj {
    Null,
    Bool,
    Int(i64),
    Real,
    Name(Vec<u8>),
    Str(Vec<u8>),
    Array(Vec<Obj>),
    Dict(Dict),
    Ref(u32),
    /// A stream: its dictionary and the range of its raw bytes in the file.
    Stream(Dict, usize, usize),
}

type Dict = Vec<(Vec<u8>, Obj)>;

fn get<'a>(d: &'a Dict, key: &[u8]) -> Option<&'a Obj> {
    d.iter().rev().find(|(k, _)| k == key).map(|(_, v)| v)
}

fn is_ws(c: u8) -> bool {
    matches!(c, 0 | 9 | 10 | 12 | 13 | 32)
}

fn is_delim(c: u8) -> bool {
    matches!(c, b'(' | b')' | b'<' | b'>' | b'[' | b']' | b'{' | b'}' | b'/' | b'%')
}

struct Lexer<'a> {
    b: &'a [u8],
    pos: usize,
    depth: usize,
    /// Elements the document may still parse, shared by all its lexers.
    budget: &'a Cell<usize>,
}

/// A string at most, in bytes: a longer one is no object of this reader.
const MAX_STRING: usize = 1 << 20;
/// A name at most, in bytes (PDF allows 127).
const MAX_NAME: usize = 256;
/// Bytes scanned or lexed between two looks at the clock.
const TIME_EVERY: usize = 1 << 20;

type Res<T> = Result<T, PdfError>;

/// A token that is no object: the parser gives up on this one object.
const BAD: PdfError = PdfError::Limit("syntax");

impl<'a> Lexer<'a> {
    fn new(b: &'a [u8], pos: usize, depth: usize, budget: &'a Cell<usize>) -> Self {
        Lexer { b, pos, depth, budget }
    }

    fn skip_ws(&mut self) {
        while self.pos < self.b.len() {
            let c = self.b[self.pos];
            if is_ws(c) {
                self.pos += 1;
            } else if c == b'%' {
                while self.pos < self.b.len() && self.b[self.pos] != b'\n' && self.b[self.pos] != b'\r' {
                    self.pos += 1;
                }
            } else {
                break;
            }
        }
    }

    fn peek(&self) -> Option<u8> {
        self.b.get(self.pos).copied()
    }

    fn starts(&self, s: &[u8]) -> bool {
        self.b[self.pos.min(self.b.len())..].starts_with(s)
    }

    /// One object at the position; `level` the nesting so far.
    fn object(&mut self, level: usize) -> Res<Obj> {
        if level > self.depth {
            return Err(PdfError::Limit("depth"));
        }
        let left = self.budget.get();
        if left == 0 {
            return Err(PdfError::Limit("elements"));
        }
        self.budget.set(left - 1);
        self.skip_ws();
        let c = self.peek().ok_or(BAD)?;
        match c {
            b'<' if self.starts(b"<<") => {
                self.pos += 2;
                let mut d = Dict::new();
                loop {
                    self.skip_ws();
                    if self.starts(b">>") {
                        self.pos += 2;
                        return Ok(Obj::Dict(d));
                    }
                    let k = match self.object(level + 1)? {
                        Obj::Name(n) => n,
                        _ => return Err(BAD),
                    };
                    let v = self.object(level + 1)?;
                    d.push((k, v));
                }
            }
            b'<' => {
                self.pos += 1;
                let mut out = Vec::new();
                let mut half: Option<u8> = None;
                loop {
                    let c = self.peek().ok_or(BAD)?;
                    self.pos += 1;
                    if c == b'>' {
                        break;
                    }
                    if is_ws(c) {
                        continue;
                    }
                    let v = (c as char).to_digit(16).ok_or(BAD)? as u8;
                    if out.len() >= MAX_STRING {
                        return Err(BAD);
                    }
                    match half.take() {
                        Some(h) => out.push(h << 4 | v),
                        None => half = Some(v),
                    }
                }
                if let Some(h) = half {
                    out.push(h << 4);
                }
                Ok(Obj::Str(out))
            }
            b'(' => {
                self.pos += 1;
                self.literal().map(Obj::Str)
            }
            b'[' => {
                self.pos += 1;
                let mut a = Vec::new();
                loop {
                    self.skip_ws();
                    if self.peek() == Some(b']') {
                        self.pos += 1;
                        return Ok(Obj::Array(a));
                    }
                    a.push(self.object(level + 1)?);
                }
            }
            b'/' => {
                self.pos += 1;
                let mut n = Vec::new();
                while let Some(c) = self.peek() {
                    if is_ws(c) || is_delim(c) {
                        break;
                    }
                    self.pos += 1;
                    if c == b'#' && self.pos + 1 < self.b.len() {
                        let h = std::str::from_utf8(&self.b[self.pos..self.pos + 2]).ok().and_then(|s| u8::from_str_radix(s, 16).ok());
                        if let Some(h) = h {
                            n.push(h);
                            self.pos += 2;
                            continue;
                        }
                    }
                    n.push(c);
                    if n.len() > MAX_NAME {
                        return Err(BAD);
                    }
                }
                Ok(Obj::Name(n))
            }
            b'+' | b'-' | b'.' | b'0'..=b'9' => {
                let (n, real) = self.number()?;
                if real {
                    return Ok(Obj::Real);
                }
                // `N G R`: a reference
                let save = self.pos;
                self.skip_ws();
                if let Some(b'0'..=b'9') = self.peek() {
                    if let Ok((_, false)) = self.number() {
                        self.skip_ws();
                        if self.peek() == Some(b'R') && self.b.get(self.pos + 1).is_none_or(|c| is_ws(*c) || is_delim(*c)) {
                            self.pos += 1;
                            return Ok(Obj::Ref(u32::try_from(n).map_err(|_| BAD)?));
                        }
                    }
                }
                self.pos = save;
                Ok(Obj::Int(n))
            }
            _ => {
                let start = self.pos;
                while let Some(c) = self.peek() {
                    if is_ws(c) || is_delim(c) {
                        break;
                    }
                    self.pos += 1;
                }
                match &self.b[start..self.pos] {
                    b"true" | b"false" => Ok(Obj::Bool),
                    b"null" => Ok(Obj::Null),
                    _ => Err(BAD),
                }
            }
        }
    }

    fn number(&mut self) -> Res<(i64, bool)> {
        let start = self.pos;
        let mut real = false;
        while let Some(c) = self.peek() {
            match c {
                b'0'..=b'9' | b'+' | b'-' => {}
                b'.' => real = true,
                _ => break,
            }
            self.pos += 1;
        }
        let s = std::str::from_utf8(&self.b[start..self.pos]).map_err(|_| BAD)?;
        if real {
            return Ok((0, true));
        }
        s.parse::<i64>().map(|n| (n, false)).map_err(|_| BAD)
    }

    /// A literal string after its `(`.
    fn literal(&mut self) -> Res<Vec<u8>> {
        let mut out = Vec::new();
        let mut open = 1usize;
        loop {
            if out.len() >= MAX_STRING {
                return Err(BAD);
            }
            let c = self.peek().ok_or(BAD)?;
            self.pos += 1;
            match c {
                b'(' => {
                    open += 1;
                    out.push(c);
                }
                b')' => {
                    open -= 1;
                    if open == 0 {
                        return Ok(out);
                    }
                    out.push(c);
                }
                b'\\' => {
                    let e = self.peek().ok_or(BAD)?;
                    self.pos += 1;
                    match e {
                        b'n' => out.push(b'\n'),
                        b'r' => out.push(b'\r'),
                        b't' => out.push(b'\t'),
                        b'b' => out.push(8),
                        b'f' => out.push(12),
                        b'\r' => {
                            if self.peek() == Some(b'\n') {
                                self.pos += 1;
                            }
                        }
                        b'\n' => {}
                        b'0'..=b'7' => {
                            let mut v = (e - b'0') as u32;
                            for _ in 0..2 {
                                match self.peek() {
                                    Some(d @ b'0'..=b'7') => {
                                        v = v * 8 + (d - b'0') as u32;
                                        self.pos += 1;
                                    }
                                    _ => break,
                                }
                            }
                            out.push(v as u8);
                        }
                        other => out.push(other),
                    }
                }
                _ => out.push(c),
            }
        }
    }
}

fn find(hay: &[u8], needle: &[u8], from: usize) -> Option<usize> {
    if from >= hay.len() {
        return None;
    }
    hay[from..].windows(needle.len()).position(|w| w == needle).map(|p| p + from)
}

/// The objects of a file, by number (the last definition wins).
struct Doc<'a> {
    b: &'a [u8],
    objs: HashMap<u32, Obj>,
    catalog: Option<u32>,
    encrypted: bool,
    inflated: usize,
    lim: Limits,
    /// Elements left for the whole document.
    elems: &'a Cell<usize>,
    /// Bytes scanned or lexed since the clock was last read.
    work: usize,
}

impl<'a> Doc<'a> {
    /// Counts `n` bytes of work; reads the clock every [`TIME_EVERY`].
    fn worked(&mut self, n: usize) -> Res<()> {
        self.work = self.work.saturating_add(n);
        if self.work >= TIME_EVERY {
            self.work = 0;
            self.check_time()?;
        }
        Ok(())
    }

    fn check_time(&self) -> Res<()> {
        if Instant::now() >= self.lim.deadline {
            return Err(PdfError::Timeout);
        }
        Ok(())
    }

    fn put(&mut self, n: u32, o: Obj, replace: bool) -> Res<()> {
        if !self.objs.contains_key(&n) && self.objs.len() >= self.lim.objects {
            return Err(PdfError::Limit("objects"));
        }
        if let Obj::Dict(d) | Obj::Stream(d, ..) = &o {
            if get(d, b"Type") == Some(&Obj::Name(b"Catalog".to_vec())) && (replace || self.catalog.is_none()) {
                self.catalog = Some(n);
            }
            if get(d, b"Type") == Some(&Obj::Name(b"XRef".to_vec())) && get(d, b"Encrypt").is_some() {
                self.encrypted = true;
            }
        }
        if replace || !self.objs.contains_key(&n) {
            self.objs.insert(n, o);
        }
        Ok(())
    }

    /// Scans the file for `N G obj` and `trailer`.
    fn scan(&mut self) -> Res<()> {
        let b = self.b;
        let elems = self.elems;
        let mut at = 0;
        while let Some(p) = find(b, b"obj", at) {
            // the bytes searched, then those lexed: the clock by work done
            self.worked(p + 3 - at)?;
            at = p + 3;
            if b.get(p + 3).is_some_and(|c| !is_ws(*c) && !is_delim(*c)) {
                continue;
            }
            let Some(n) = obj_number(b, p) else { continue };
            let mut lx = Lexer::new(b, p + 3, self.lim.depth, elems);
            let o = lx.object(0);
            self.worked(lx.pos.saturating_sub(p + 3))?;
            let o = match o {
                Ok(o) => o,
                Err(PdfError::Limit("syntax")) => continue,
                Err(e) => return Err(e),
            };
            lx.skip_ws();
            let o = match o {
                Obj::Dict(d) if lx.starts(b"stream") => {
                    let mut s = lx.pos + 6;
                    if b.get(s) == Some(&b'\r') {
                        s += 1;
                    }
                    if b.get(s) == Some(&b'\n') {
                        s += 1;
                    }
                    let by_len = match get(&d, b"Length") {
                        Some(Obj::Int(l)) if *l >= 0 => usize::try_from(*l).ok().and_then(|l| s.checked_add(l)).filter(|e| *e <= b.len() && {
                            let mut t = Lexer::new(b, *e, 1, elems);
                            t.skip_ws();
                            t.starts(b"endstream")
                        }),
                        _ => None,
                    };
                    let end = match by_len {
                        Some(e) => e,
                        None => {
                            let found = find(b, b"endstream", s);
                            // the bytes searched count, found or not
                            self.worked(found.unwrap_or(b.len()).saturating_sub(s))?;
                            match found {
                                Some(e) => e,
                                None => continue,
                            }
                        }
                    };
                    at = end;
                    Obj::Stream(d, s, end)
                }
                o => {
                    at = lx.pos.max(at);
                    o
                }
            };
            self.put(n, o, true)?;
        }
        let mut at = 0;
        while let Some(p) = find(b, b"trailer", at) {
            self.worked(p + 7 - at)?;
            at = p + 7;
            let mut lx = Lexer::new(b, at, self.lim.depth, elems);
            let o = lx.object(0);
            self.worked(lx.pos.saturating_sub(at))?;
            if let Err(e @ (PdfError::Limit("elements") | PdfError::Limit("depth"))) = o {
                return Err(e);
            }
            if let Ok(Obj::Dict(d)) = o {
                if get(&d, b"Encrypt").is_some() {
                    self.encrypted = true;
                }
                if let Some(Obj::Ref(r)) = get(&d, b"Root") {
                    if self.objs.contains_key(r) {
                        self.catalog = Some(*r);
                    }
                }
            }
        }
        Ok(())
    }

    /// Expands the object streams: their objects fill numbers no direct
    /// object has.
    fn expand(&mut self) -> Res<()> {
        let streams: Vec<(Dict, usize, usize)> = self
            .objs
            .values()
            .filter_map(|o| match o {
                Obj::Stream(d, s, e) if get(d, b"Type") == Some(&Obj::Name(b"ObjStm".to_vec())) => Some((d.clone(), *s, *e)),
                _ => None,
            })
            .collect();
        for (d, s, e) in streams {
            self.check_time()?;
            let data = match self.decode(&d, s, e, self.lim.stream) {
                Ok(v) => v,
                Err(FileError::TooLarge) => return Err(PdfError::Limit("inflate")),
                Err(_) => continue,
            };
            let (Some(Obj::Int(n)), Some(Obj::Int(first))) = (get(&d, b"N"), get(&d, b"First")) else { continue };
            let (Ok(n), Ok(first)) = (usize::try_from(*n), usize::try_from(*first)) else { continue };
            if n > self.lim.objects {
                return Err(PdfError::Limit("objects"));
            }
            let elems = self.elems;
            let mut head = Lexer::new(&data, 0, 1, elems);
            let mut pairs: Vec<(u32, usize)> = Vec::with_capacity(n.min(4096));
            for _ in 0..n {
                let (Ok(Obj::Int(num)), Ok(Obj::Int(off))) = (head.object(0), head.object(0)) else { break };
                let (Ok(num), Ok(off)) = (u32::try_from(num), usize::try_from(off)) else { break };
                pairs.push((num, off));
            }
            if !offsets_fit(&pairs, first, data.len()) {
                // repeated or overlapping offsets: one object read again and
                // again; the stream is not taken
                continue;
            }
            for (i, &(num, off)) in pairs.iter().enumerate() {
                if i % 256 == 255 {
                    self.check_time()?;
                }
                // each object within its own span, up to the next one
                let start = first + off;
                let end = pairs.get(i + 1).map_or(data.len(), |p| first + p.1);
                let mut lx = Lexer::new(&data[..end], start, self.lim.depth, elems);
                let o = lx.object(0);
                self.worked(lx.pos.saturating_sub(start))?;
                match o {
                    Ok(o) => self.put(num, o, false)?,
                    Err(PdfError::Limit("syntax")) => {}
                    Err(e) => return Err(e),
                }
            }
        }
        Ok(())
    }

    /// The decoded bytes of a stream (FlateDecode or none).
    fn decode(&mut self, d: &Dict, s: usize, e: usize, max: usize) -> Result<Vec<u8>, FileError> {
        let raw = self.b.get(s..e).ok_or(FileError::Damaged)?;
        let filters: Vec<Vec<u8>> = match get(d, b"Filter").map(|f| self.resolve(f)) {
            None | Some(Obj::Null) => vec![],
            Some(Obj::Name(n)) => vec![n.clone()],
            Some(Obj::Array(a)) => a.iter().map(|f| match self.resolve(f) { Obj::Name(n) => Ok(n.clone()), _ => Err(FileError::Filter) }).collect::<Result<_, _>>()?,
            Some(_) => return Err(FileError::Filter),
        };
        let predicted = |p: Option<&Obj>| match p {
            Some(Obj::Dict(p)) => matches!(get(p, b"Predictor"), Some(Obj::Int(n)) if *n > 1),
            Some(Obj::Array(a)) => a.iter().any(|x| matches!(x, Obj::Dict(p) if matches!(get(p, b"Predictor"), Some(Obj::Int(n)) if *n > 1))),
            _ => false,
        };
        if predicted(get(d, b"DecodeParms")) {
            return Err(FileError::Filter);
        }
        let cap = max.min(self.lim.stream).min(self.lim.total.saturating_sub(self.inflated));
        let mut data = raw.to_vec();
        if data.len() > cap {
            return Err(FileError::TooLarge);
        }
        for f in filters {
            if f != b"FlateDecode" && f != b"Fl" {
                return Err(FileError::Filter);
            }
            data = inflate(&data, cap)?;
        }
        self.inflated += data.len();
        Ok(data)
    }

    fn resolve<'b>(&'b self, mut o: &'b Obj) -> &'b Obj {
        for _ in 0..16 {
            match o {
                Obj::Ref(r) => match self.objs.get(r) {
                    Some(x) => o = x,
                    None => return &Obj::Null,
                },
                _ => return o,
            }
        }
        &Obj::Null
    }

    fn dict<'b>(&'b self, o: &'b Obj) -> Option<&'b Dict> {
        match self.resolve(o) {
            Obj::Dict(d) | Obj::Stream(d, ..) => Some(d),
            _ => None,
        }
    }

    /// The file specifications of the catalog: the `EmbeddedFiles` name
    /// tree first, then `AF`.
    fn filespecs(&self) -> Res<Vec<Obj>> {
        let Some(cat) = self.catalog.and_then(|c| self.objs.get(&c)).and_then(|c| self.dict(c)) else { return Ok(vec![]) };
        let mut out = Vec::new();
        let root = get(cat, b"Names").and_then(|n| self.dict(n)).and_then(|n| get(n, b"EmbeddedFiles"));
        if let Some(root) = root {
            let mut stack: Vec<(&Obj, usize)> = vec![(root, 0)];
            let mut seen: HashSet<u32> = HashSet::new();
            let mut nodes = 0usize;
            while let Some((node, level)) = stack.pop() {
                self.check_time()?;
                if let Obj::Ref(r) = node {
                    if !seen.insert(*r) {
                        continue;
                    }
                }
                nodes += 1;
                if level > self.lim.tree || nodes > self.lim.objects {
                    return Err(PdfError::Limit("name tree"));
                }
                let Some(d) = self.dict(node) else { continue };
                if let Some(Obj::Array(names)) = get(d, b"Names").map(|n| self.resolve(n)) {
                    for pair in names.chunks(2) {
                        if let [_, spec] = pair {
                            out.push(spec.clone());
                        }
                    }
                }
                if let Some(Obj::Array(kids)) = get(d, b"Kids").map(|k| self.resolve(k)) {
                    for k in kids.iter().rev() {
                        stack.push((k, level + 1));
                    }
                }
                if out.len() > self.lim.files {
                    return Err(PdfError::Limit("files"));
                }
            }
        }
        if let Some(Obj::Array(af)) = get(cat, b"AF").map(|a| self.resolve(a)) {
            out.extend(af.iter().cloned());
        }
        Ok(out)
    }
}

/// Whether the offsets of an object stream rise strictly, each object
/// number once, all inside the data.
fn offsets_fit(pairs: &[(u32, usize)], first: usize, len: usize) -> bool {
    let mut nums = HashSet::new();
    let mut last: Option<usize> = None;
    for &(num, off) in pairs {
        if !nums.insert(num) || last.is_some_and(|l| off <= l) || first.checked_add(off).is_none_or(|a| a >= len) {
            return false;
        }
        last = Some(off);
    }
    true
}

/// The object number before `obj` at `p` (`N G obj`), if the bytes say so.
fn obj_number(b: &[u8], p: usize) -> Option<u32> {
    let mut i = p;
    let skip_ws = |i: &mut usize| {
        let s = *i;
        while *i > 0 && is_ws(b[*i - 1]) {
            *i -= 1;
        }
        *i < s
    };
    let digits = |i: &mut usize| {
        let e = *i;
        while *i > 0 && b[*i - 1].is_ascii_digit() {
            *i -= 1;
        }
        (*i < e && e - *i <= 10).then(|| std::str::from_utf8(&b[*i..e]).ok()).flatten()
    };
    if !skip_ws(&mut i) {
        return None;
    }
    digits(&mut i)?;
    if !skip_ws(&mut i) {
        return None;
    }
    let n = digits(&mut i)?;
    if i > 0 && !is_ws(b[i - 1]) && !is_delim(b[i - 1]) {
        return None;
    }
    n.parse().ok()
}

/// Inflates zlib data (raw deflate if the header is missing), at most `cap`
/// bytes.
fn inflate(data: &[u8], cap: usize) -> Result<Vec<u8>, FileError> {
    fn read_all(mut r: impl Read, cap: usize) -> Result<Vec<u8>, FileError> {
        let mut out = Vec::new();
        let mut buf = [0u8; 16384];
        loop {
            match r.read(&mut buf) {
                Ok(0) => return Ok(out),
                Ok(n) => {
                    if out.len() + n > cap {
                        return Err(FileError::TooLarge);
                    }
                    out.extend_from_slice(&buf[..n]);
                }
                // a stream cut short at its end still gives what it had
                Err(_) if !out.is_empty() => return Ok(out),
                Err(_) => return Err(FileError::Damaged),
            }
        }
    }
    match read_all(flate2::read::ZlibDecoder::new(data), cap) {
        Err(FileError::Damaged) => read_all(flate2::read::DeflateDecoder::new(data), cap),
        r => r,
    }
}

/// A text string of PDF: UTF-16BE with its mark, else (nearly) Latin-1.
fn text(b: &[u8]) -> String {
    if let Some(rest) = b.strip_prefix(&[0xFE, 0xFF]) {
        let u: Vec<u16> = rest.chunks(2).map(|c| u16::from_be_bytes([c[0], *c.get(1).unwrap_or(&0)])).collect();
        return String::from_utf16_lossy(&u);
    }
    if let Some(rest) = b.strip_prefix(&[0xEF, 0xBB, 0xBF]) {
        return String::from_utf8_lossy(rest).into_owned();
    }
    b.iter().map(|c| *c as char).collect()
}

/// Whether the bytes look like a PDF (the header within the first KiB).
pub fn is_pdf(b: &[u8]) -> bool {
    find(&b[..b.len().min(1024)], b"%PDF-", 0).is_some()
}

/// The files embedded in the PDF `b`, in the order of the name tree and
/// then of `AF`, each stream once.
pub fn embedded_files(b: &[u8], lim: &Limits) -> Result<Vec<Embedded>, PdfError> {
    let elems = Cell::new(lim.elements);
    let mut doc = Doc { b, objs: HashMap::new(), catalog: None, encrypted: false, inflated: 0, lim: *lim, elems: &elems, work: 0 };
    doc.scan()?;
    if doc.encrypted {
        return Err(PdfError::Encrypted);
    }
    doc.expand()?;
    if doc.encrypted {
        return Err(PdfError::Encrypted);
    }
    let specs = doc.filespecs()?;
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for spec in specs {
        doc.check_time()?;
        let Some(d) = doc.dict(&spec).cloned() else { continue };
        let name = [b"UF".as_slice(), b"F".as_slice()].iter().find_map(|k| match get(&d, k).map(|n| doc.resolve(n)) {
            Some(Obj::Str(s)) => Some(text(s)),
            _ => None,
        });
        let Some(ef) = get(&d, b"EF").and_then(|e| doc.dict(e)).cloned() else { continue };
        let Some(sref) = get(&ef, b"F").or_else(|| get(&ef, b"UF")).cloned() else { continue };
        if let Obj::Ref(r) = &sref {
            if !seen.insert(*r) {
                continue;
            }
        }
        let data = match doc.resolve(&sref).clone() {
            Obj::Stream(sd, s, e) => doc.decode(&sd, s, e, lim.file),
            _ => Err(FileError::Damaged),
        };
        out.push(Embedded { name: name.unwrap_or_default(), data });
        if out.len() > lim.files {
            return Err(PdfError::Limit("files"));
        }
    }
    Ok(out)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::io::Write;
    use std::time::Duration;

    pub(crate) fn limits() -> Limits {
        Limits { depth: 64, objects: 10_000, stream: 1 << 20, total: 4 << 20, tree: 16, files: 100, file: 1 << 20, elements: 2_000_000, deadline: Instant::now() + Duration::from_secs(10) }
    }

    pub(crate) fn deflate(b: &[u8]) -> Vec<u8> {
        let mut z = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
        z.write_all(b).unwrap();
        z.finish().unwrap()
    }

    /// A tiny PDF/A-3-like file with `files` (name, bytes) embedded,
    /// compressed, in the name tree.
    pub(crate) fn pdf_with(files: &[(&str, &[u8])]) -> Vec<u8> {
        let mut objs: Vec<Vec<u8>> = vec![];
        let mut names = String::new();
        let n0 = 3;
        for (i, (name, data)) in files.iter().enumerate() {
            let stream = n0 + i * 2;
            let spec = stream + 1;
            let z = deflate(data);
            let mut s = format!("<< /Type /EmbeddedFile /Subtype /text#2Fxml /Filter /FlateDecode /Length {} >>\nstream\n", z.len()).into_bytes();
            s.extend_from_slice(&z);
            s.extend_from_slice(b"\nendstream");
            objs.push(s);
            objs.push(format!("<< /Type /Filespec /F ({name}) /UF ({name}) /AFRelationship /Alternative /EF << /F {stream} 0 R >> >>").into_bytes());
            names.push_str(&format!("({name}) {spec} 0 R "));
        }
        let mut out = b"%PDF-1.7\n%\xE2\xE3\xCF\xD3\n".to_vec();
        out.extend_from_slice(format!("1 0 obj\n<< /Type /Catalog /Pages 2 0 R /Names << /EmbeddedFiles << /Names [{names}] >> >> >>\nendobj\n").as_bytes());
        out.extend_from_slice(b"2 0 obj\n<< /Type /Pages /Kids [] /Count 0 >>\nendobj\n");
        for (i, o) in objs.iter().enumerate() {
            out.extend_from_slice(format!("{} 0 obj\n", n0 + i).as_bytes());
            out.extend_from_slice(o);
            out.extend_from_slice(b"\nendobj\n");
        }
        out.extend_from_slice(b"trailer\n<< /Root 1 0 R >>\n%%EOF\n");
        out
    }

    #[test]
    fn reads_the_files_of_the_name_tree() {
        let pdf = pdf_with(&[("factur-x.xml", b"<a/>"), ("other.txt", b"x")]);
        assert!(is_pdf(&pdf));
        let f = embedded_files(&pdf, &limits()).unwrap();
        assert_eq!(f.len(), 2);
        assert_eq!(f[0].name, "factur-x.xml");
        assert_eq!(f[0].data.as_deref().unwrap(), b"<a/>");
        assert_eq!(f[1].data.as_deref().unwrap(), b"x");
    }

    #[test]
    fn a_pdf_without_files_has_none() {
        let pdf = b"%PDF-1.4\n1 0 obj << /Type /Catalog /Pages 2 0 R >> endobj\n2 0 obj << /Type /Pages /Kids [] /Count 0 >> endobj\ntrailer << /Root 1 0 R >>\n";
        assert!(embedded_files(pdf, &limits()).unwrap().is_empty());
        // not a PDF at all: nothing found, no panic
        assert!(embedded_files(b"garbage obj obj 1 0 obj <<", &limits()).unwrap().is_empty());
    }

    #[test]
    fn objects_in_an_object_stream_and_kids_of_the_tree() {
        // catalog and file spec inside an object stream, the tree with kids
        let xml = b"<x/>";
        let z = deflate(xml);
        let body0 = "<< /Type /Catalog /Names << /EmbeddedFiles 5 0 R >> >>";
        let body5 = "<< /Kids [6 0 R] >>";
        let body6 = "<< /Names [(zugferd-invoice.xml) << /F (zugferd-invoice.xml) /EF << /F 4 0 R >> >>] >>";
        let mut parts = String::new();
        let mut offs = vec![];
        for b in [body0, body5, body6] {
            offs.push(parts.len());
            parts.push_str(b);
            parts.push(' ');
        }
        let head = format!("1 {} 5 {} 6 {} ", offs[0], offs[1], offs[2]);
        let stm = deflate(format!("{head}{parts}").as_bytes());
        let mut pdf = b"%PDF-1.7\n".to_vec();
        pdf.extend_from_slice(format!("3 0 obj\n<< /Type /ObjStm /N 3 /First {} /Filter /FlateDecode /Length {} >>\nstream\n", head.len(), stm.len()).as_bytes());
        pdf.extend_from_slice(&stm);
        pdf.extend_from_slice(b"\nendstream\nendobj\n");
        pdf.extend_from_slice(b"4 0 obj\n<< /Filter /FlateDecode /Length 7 0 R >>\nstream\n");
        pdf.extend_from_slice(&z);
        pdf.extend_from_slice(b"\nendstream\nendobj\n");
        pdf.extend_from_slice(format!("7 0 obj {} endobj\n", z.len()).as_bytes());
        let f = embedded_files(&pdf, &limits()).unwrap();
        assert_eq!(f.len(), 1);
        assert_eq!(f[0].name, "zugferd-invoice.xml");
        assert_eq!(f[0].data.as_deref().unwrap(), xml);
    }

    #[test]
    fn deep_nesting_stops_at_the_bound() {
        let mut pdf = b"%PDF-1.7\n1 0 obj\n".to_vec();
        pdf.extend(std::iter::repeat_n(b'[', 200_000));
        pdf.extend_from_slice(b"\nendobj\n");
        assert_eq!(embedded_files(&pdf, &limits()).unwrap_err(), PdfError::Limit("depth"));
        let mut pdf = b"%PDF-1.7\n1 0 obj\n".to_vec();
        for _ in 0..100_000 {
            pdf.extend_from_slice(b"<< /A ");
        }
        assert_eq!(embedded_files(&pdf, &limits()).unwrap_err(), PdfError::Limit("depth"));
    }

    #[test]
    fn a_huge_stream_is_cut_at_its_bound() {
        let bomb = vec![0u8; 8 << 20];
        let pdf = pdf_with(&[("factur-x.xml", &bomb)]);
        // the compressed file is small, its content is not
        assert!(pdf.len() < 64 << 10, "{}", pdf.len());
        let f = embedded_files(&pdf, &limits()).unwrap();
        assert_eq!(f[0].data, Err(FileError::TooLarge));
        // an object stream as large ends the reading
        let stm = deflate(&bomb);
        let mut pdf = b"%PDF-1.7\n".to_vec();
        pdf.extend_from_slice(format!("3 0 obj\n<< /Type /ObjStm /N 1 /First 4 /Filter /FlateDecode /Length {} >>\nstream\n", stm.len()).as_bytes());
        pdf.extend_from_slice(&stm);
        pdf.extend_from_slice(b"\nendstream\nendobj\n");
        assert_eq!(embedded_files(&pdf, &limits()).unwrap_err(), PdfError::Limit("inflate"));
    }

    /// An embedded file inflates only to its own cap, below the whole
    /// document's: a bomb of an attachment stops early, and the inflated
    /// bytes left for other streams are not used up by it.
    #[test]
    fn an_embedded_file_inflates_only_to_its_own_cap() {
        let mut l = limits();
        l.file = 1000;
        l.stream = 4 << 20;
        let big = vec![b' '; 3 << 20];
        let pdf = pdf_with(&[("factur-x.xml", &big), ("small.xml", b"<a/>")]);
        let f = embedded_files(&pdf, &l).unwrap();
        assert_eq!(f[0].data, Err(FileError::TooLarge));
        assert_eq!(f[1].data.as_deref().unwrap(), b"<a/>");
        // the cap stops the inflation itself, not a check after it
        let cut = inflate(&deflate(&big), 1000);
        assert_eq!(cut, Err(FileError::TooLarge));
    }

    #[test]
    fn a_circle_in_the_tree_and_the_time_are_bounded() {
        let pdf = b"%PDF-1.7\n1 0 obj << /Type /Catalog /Names << /EmbeddedFiles 2 0 R >> >> endobj\n2 0 obj << /Kids [3 0 R] >> endobj\n3 0 obj << /Kids [2 0 R 3 0 R] >> endobj\n";
        assert!(embedded_files(pdf, &limits()).unwrap().is_empty());
        let mut l = limits();
        l.deadline = Instant::now();
        let many: Vec<u8> = (0..2000).flat_map(|i| format!("{i} 0 obj ({}) endobj\n", "x".repeat(1000)).into_bytes()).collect();
        assert_eq!(embedded_files(&many, &l).unwrap_err(), PdfError::Timeout);
    }

    #[test]
    fn an_encrypted_pdf_is_named_so() {
        let pdf = b"%PDF-1.7\n1 0 obj << /Type /Catalog >> endobj\ntrailer << /Root 1 0 R /Encrypt 9 0 R >>\n";
        assert_eq!(embedded_files(pdf, &limits()).unwrap_err(), PdfError::Encrypted);
    }

    #[test]
    fn other_filters_are_named_so() {
        let pdf = b"%PDF-1.7\n1 0 obj << /Type /Catalog /Names << /EmbeddedFiles << /Names [(a.xml) 2 0 R] >> >> >> endobj\n2 0 obj << /F (a.xml) /EF << /F 3 0 R >> >> endobj\n3 0 obj << /Filter /LZWDecode /Length 3 >>\nstream\nabc\nendstream endobj\n";
        let f = embedded_files(pdf, &limits()).unwrap();
        assert_eq!(f[0].data, Err(FileError::Filter));
    }

    /// A PDF with one object stream (object 3) of `n` objects.
    fn objstm_pdf(head: &str, body: &str, n: usize) -> Vec<u8> {
        let stm = deflate(format!("{head}{body}").as_bytes());
        let mut pdf = b"%PDF-1.7\n".to_vec();
        pdf.extend_from_slice(format!("3 0 obj\n<< /Type /ObjStm /N {n} /First {} /Filter /FlateDecode /Length {} >>\nstream\n", head.len(), stm.len()).as_bytes());
        pdf.extend_from_slice(&stm);
        pdf.extend_from_slice(b"\nendstream\nendobj\n");
        pdf
    }

    /// H2: one object named again and again in an object stream would be
    /// parsed each time; such a stream is not taken.
    #[test]
    fn an_object_stream_with_repeated_or_overlapping_offsets_is_not_taken() {
        let body = "<< /Type /Catalog /K [1 2 3 4 5 6 7 8 9 10] >>";
        let head: String = (0..2000).map(|i| format!("{} 0 ", i + 10)).collect();
        let mut l = limits();
        l.elements = 5000;
        // 2000 x 12 elements read from the same offset would pass the bound
        assert!(embedded_files(&objstm_pdf(&head, body, 2000), &l).unwrap().is_empty());
        assert!(!offsets_fit(&[(1, 0), (2, 0)], 4, 100));
        assert!(!offsets_fit(&[(1, 10), (2, 5)], 4, 100));
        assert!(!offsets_fit(&[(1, 0), (1, 5)], 4, 100));
        assert!(!offsets_fit(&[(1, 0), (2, 200)], 4, 100));
        assert!(offsets_fit(&[(1, 0), (2, 5)], 4, 100));
        // and the clock is read inside it
        let head: String = (0..600).map(|i| format!("{} {} ", i + 10, i * 5)).collect();
        let body = "null ".repeat(600);
        let mut l = limits();
        l.deadline = Instant::now();
        assert_eq!(embedded_files(&objstm_pdf(&head, &body, 600), &l).unwrap_err(), PdfError::Timeout);
    }

    /// H3: one count of elements for the whole document, not per object.
    #[test]
    fn one_count_of_elements_for_the_whole_document() {
        let many: Vec<u8> = (0..600).flat_map(|i| format!("{i} 0 obj [1 2] endobj\n").into_bytes()).collect();
        let mut l = limits();
        l.elements = 1000;
        assert_eq!(embedded_files(&many, &l).unwrap_err(), PdfError::Limit("elements"));
        l.elements = 2000;
        assert!(embedded_files(&many, &l).unwrap().is_empty());
    }

    /// H4: the clock by bytes worked, in the scan and the trailer loop;
    /// long strings and names are no objects.
    #[test]
    fn the_clock_runs_by_bytes_and_long_strings_are_no_objects() {
        let mut l = limits();
        l.deadline = Instant::now();
        for start in [b"1 0 obj (".as_slice(), b"trailer (".as_slice()] {
            let mut pdf = b"%PDF-1.7\n".to_vec();
            for _ in 0..4 {
                pdf.extend_from_slice(start);
                pdf.extend(std::iter::repeat_n(b'a', 600_000));
            }
            assert_eq!(embedded_files(&pdf, &l).unwrap_err(), PdfError::Timeout, "{:?}", std::str::from_utf8(start));
        }
        // the search for `endstream` of a stream without a usable length
        let mut pdf = b"%PDF-1.7\n1 0 obj << /Length 9 0 R >>\nstream\n".to_vec();
        pdf.extend(std::iter::repeat_n(b'z', 2 << 20));
        assert_eq!(embedded_files(&pdf, &l).unwrap_err(), PdfError::Timeout);
        let with = |x: usize| {
            let mut pdf = b"%PDF-1.7\n1 0 obj << /Type /Catalog /X (".to_vec();
            pdf.extend(std::iter::repeat_n(b'a', x));
            pdf.extend_from_slice(b") /Names << /EmbeddedFiles << /Names [(a.xml) 2 0 R] >> >> >> endobj\n2 0 obj << /F (a.xml) /EF << /F 3 0 R >> >> endobj\n3 0 obj << /Length 4 >>\nstream\n<a/>\nendstream endobj\n");
            embedded_files(&pdf, &limits()).unwrap().len()
        };
        assert_eq!(with(10), 1);
        assert_eq!(with(MAX_STRING + 10), 0);
        let budget = Cell::new(10);
        let name = format!("/{}", "n".repeat(MAX_NAME + 1));
        assert_eq!(Lexer::new(name.as_bytes(), 0, 8, &budget).object(0), Err(BAD));
        let hex = format!("<{}>", "41".repeat(MAX_STRING + 1));
        assert_eq!(Lexer::new(hex.as_bytes(), 0, 8, &budget).object(0), Err(BAD));
    }

    #[test]
    fn strings_and_names_decode() {
        let budget = Cell::new(100);
        let mut lx = Lexer::new(br"(a\(b\)\101\
c) <FEFF0041> /N#41me [1 0 R 2.5 -3]", 0, 8, &budget);
        assert_eq!(lx.object(0).unwrap(), Obj::Str(b"a(b)Ac".to_vec()));
        assert_eq!(text(match &lx.object(0).unwrap() { Obj::Str(s) => s, _ => unreachable!() }), "A");
        assert_eq!(lx.object(0).unwrap(), Obj::Name(b"NAme".to_vec()));
        assert_eq!(lx.object(0).unwrap(), Obj::Array(vec![Obj::Ref(1), Obj::Real, Obj::Int(-3)]));
    }
}
