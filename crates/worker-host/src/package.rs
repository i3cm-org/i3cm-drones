//! Worker packages: `<name>-<version>.tar.gz` with `worker.json`,
//! `worker.wasm` and `SHA256SUMS`, signed with ed25519 over the SHA-256 of
//! the package (hex in `<package>.sig` or in the header `I3cm-Signature`).
//! The frame checks the signature itself; an unsigned package is refused
//! unless the caller allows it explicitly (development tenants).

use ed25519_dalek::{Signature, VerifyingKey};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::io::Read;

/// The world this host implements; a package must name the same package
/// and minor version.
pub const WORLD: &str = "i3cm:worker@0.1.0";

#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    pub name: String,
    pub version: String,
    pub world: String,
    #[serde(default)]
    pub description: Option<String>,
    /// Logical tool names the worker calls through `run-tool`; empty: none.
    #[serde(default)]
    pub tools: Vec<String>,
    /// Names of the inputs the worker reads, by role (`content` for the
    /// content of an object, a text name such as `md`); empty: `content`.
    #[serde(default)]
    pub inputs: Vec<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PackageError {
    pub error_id: &'static str,
    pub description: String,
}

fn perr(error_id: &'static str, description: impl Into<String>) -> PackageError {
    PackageError { error_id, description: description.into() }
}

impl std::fmt::Display for PackageError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.error_id, self.description)
    }
}

fn unhex(s: &str) -> Option<Vec<u8>> {
    let s = s.trim();
    if !s.len().is_multiple_of(2) {
        return None;
    }
    if !s.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    (0..s.len()).step_by(2).map(|i| u8::from_str_radix(s.get(i..i + 2)?, 16).ok()).collect()
}

pub fn sha256_hex(b: &[u8]) -> String {
    Sha256::digest(b).iter().map(|x| format!("{x:02x}")).collect()
}

/// A hex public key as the package check reads it; `None` if it is not one.
/// Weak keys (small order) are refused.
pub fn parse_key(hex: &str) -> Option<VerifyingKey> {
    unhex(hex).and_then(|b| <[u8; 32]>::try_from(b.as_slice()).ok()).and_then(|b| VerifyingKey::from_bytes(&b).ok()).filter(|k| !k.is_weak())
}

/// Whether `sig_hex` is a signature of one of `keys` (hex public keys) over
/// the SHA-256 of `pkg`.
pub fn signed_by(pkg: &[u8], sig_hex: &str, keys: &[String]) -> bool {
    let digest = Sha256::digest(pkg);
    let Some(sig) = unhex(sig_hex).and_then(|b| Signature::from_slice(&b).ok()) else { return false };
    keys.iter().any(|k| parse_key(k).is_some_and(|vk| vk.verify_strict(&digest, &sig).is_ok()))
}

/// Same package and the same major.minor as [`WORLD`].
fn world_fits(w: &str) -> bool {
    let minor = |s: &str| -> Option<(String, String)> {
        let (pkg, ver) = s.split_once('@')?;
        let mut it = ver.split('.');
        Some((pkg.to_string(), format!("{}.{}", it.next()?, it.next()?)))
    };
    minor(w).is_some() && minor(w) == minor(WORLD)
}

/// Checks and unpacks a package: signature (unless `allow_unsigned` and no
/// signature is given), checksums, manifest, world. Returns the manifest and
/// the component.
pub fn open(pkg: &[u8], sig_hex: Option<&str>, keys: &[String], allow_unsigned: bool) -> Result<(Manifest, Vec<u8>), PackageError> {
    match sig_hex.filter(|s| !s.trim().is_empty()) {
        Some(sig) if !signed_by(pkg, sig, keys) => return Err(perr("worker.bad_signature", "the signature fits none of the trusted keys")),
        Some(_) => {}
        None if allow_unsigned => {}
        None => return Err(perr("worker.unsigned", "the package carries no signature")),
    }
    let mut files: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    let mut ar = tar::Archive::new(flate2::read::GzDecoder::new(pkg));
    for e in ar.entries().map_err(|e| perr("worker.bad_package", e.to_string()))? {
        let mut e = e.map_err(|e| perr("worker.bad_package", e.to_string()))?;
        if !e.header().entry_type().is_file() {
            continue;
        }
        let name = e.path().map_err(|e| perr("worker.bad_package", e.to_string()))?.to_string_lossy().trim_start_matches("./").to_string();
        let mut b = Vec::new();
        e.by_ref().take(64 << 20).read_to_end(&mut b).map_err(|e| perr("worker.bad_package", e.to_string()))?;
        files.insert(name, b);
    }
    let sums = String::from_utf8(files.get("SHA256SUMS").cloned().ok_or_else(|| perr("worker.bad_package", "no SHA256SUMS"))?).map_err(|_| perr("worker.bad_package", "SHA256SUMS not text"))?;
    let mut listed = 0;
    for line in sums.lines().filter(|l| !l.trim().is_empty()) {
        let (sum, name) = line.split_once(char::is_whitespace).ok_or_else(|| perr("worker.bad_package", format!("SHA256SUMS line {line:?}")))?;
        let name = name.trim().trim_start_matches('*');
        let data = files.get(name).ok_or_else(|| perr("worker.bad_package", format!("{name} listed but missing")))?;
        if sha256_hex(data) != sum.to_ascii_lowercase() {
            return Err(perr("worker.bad_package", format!("checksum of {name} differs")));
        }
        listed += 1;
    }
    for need in ["worker.json", "worker.wasm"] {
        if !sums.lines().any(|l| l.trim_end().ends_with(need)) {
            return Err(perr("worker.bad_package", format!("{need} not covered by SHA256SUMS")));
        }
    }
    let _ = listed;
    let m: Manifest = serde_json::from_slice(&files["worker.json"]).map_err(|e| perr("worker.bad_manifest", e.to_string()))?;
    if !world_fits(&m.world) {
        return Err(perr("worker.world_mismatch", format!("package wants {}, this host has {WORLD}", m.world)));
    }
    Ok((m, files.remove("worker.wasm").unwrap_or_default()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use ed25519_dalek::{Signer, SigningKey};

    fn pack(manifest: &str, wasm: &[u8], tamper: bool) -> Vec<u8> {
        let mut sums = format!("{}  worker.json\n{}  worker.wasm\n", sha256_hex(manifest.as_bytes()), sha256_hex(wasm));
        if tamper {
            sums = sums.replacen('a', "b", 1);
        }
        let mut b = tar::Builder::new(flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default()));
        for (n, d) in [("worker.json", manifest.as_bytes()), ("worker.wasm", wasm), ("SHA256SUMS", sums.as_bytes())] {
            let mut h = tar::Header::new_gnu();
            h.set_size(d.len() as u64);
            h.set_mode(0o644);
            h.set_cksum();
            b.append_data(&mut h, n, d).unwrap();
        }
        b.into_inner().unwrap().finish().unwrap()
    }

    fn key() -> (SigningKey, String) {
        let k = SigningKey::from_bytes(&[7u8; 32]);
        let pubhex = k.verifying_key().to_bytes().iter().map(|x| format!("{x:02x}")).collect();
        (k, pubhex)
    }

    fn sign(k: &SigningKey, pkg: &[u8]) -> String {
        k.sign(&Sha256::digest(pkg)).to_bytes().iter().map(|x| format!("{x:02x}")).collect()
    }

    const M: &str = r#"{"name":"mdplain","version":"0.1.0","world":"i3cm:worker@0.1.0","tools":[]}"#;

    #[test]
    fn signed_package_opens_and_others_are_refused() {
        let (k, pubhex) = key();
        let keys = vec![pubhex];
        let pkg = pack(M, b"\0asm", false);
        let sig = sign(&k, &pkg);
        let (m, wasm) = open(&pkg, Some(&sig), &keys, false).unwrap();
        assert_eq!((m.name.as_str(), wasm.as_slice()), ("mdplain", b"\0asm".as_slice()));
        assert_eq!(open(&pkg, None, &keys, false).unwrap_err().error_id, "worker.unsigned");
        assert!(open(&pkg, None, &[], true).is_ok(), "unsigned only when allowed");
        let other = SigningKey::from_bytes(&[9u8; 32]);
        assert_eq!(open(&pkg, Some(&sign(&other, &pkg)), &keys, false).unwrap_err().error_id, "worker.bad_signature");
        assert_eq!(open(&pkg, Some(&sig), &keys, true).map(|_| ()), Ok(()), "a signature is always checked");
        let mut changed = pkg.clone();
        let n = changed.len() - 10;
        changed[n] ^= 1;
        assert_eq!(open(&changed, Some(&sig), &keys, false).unwrap_err().error_id, "worker.bad_signature");
    }

    #[test]
    fn checksums_manifest_and_world_are_checked() {
        assert_eq!(open(&pack(M, b"x", true), None, &[], true).unwrap_err().error_id, "worker.bad_package");
        let extra = r#"{"name":"m","version":"1","world":"i3cm:worker@0.1.0","password":"x"}"#;
        assert_eq!(open(&pack(extra, b"x", false), None, &[], true).unwrap_err().error_id, "worker.bad_manifest");
        let newer = r#"{"name":"m","version":"1","world":"i3cm:worker@0.2.0"}"#;
        assert_eq!(open(&pack(newer, b"x", false), None, &[], true).unwrap_err().error_id, "worker.world_mismatch");
        let patch = r#"{"name":"m","version":"1","world":"i3cm:worker@0.1.3","inputs":["md"]}"#;
        assert_eq!(open(&pack(patch, b"x", false), None, &[], true).unwrap().0.inputs, vec!["md".to_string()]);
    }
}
