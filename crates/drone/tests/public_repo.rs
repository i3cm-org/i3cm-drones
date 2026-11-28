//! The repository is public: no references to internal documents or
//! internal process wording in sources and docs.

use std::path::{Path, PathBuf};

fn files(dir: &Path, out: &mut Vec<PathBuf>) {
    for e in std::fs::read_dir(dir).unwrap().flatten() {
        let p = e.path();
        let name = e.file_name().to_string_lossy().into_owned();
        if name == "target" || name.starts_with('.') {
            continue;
        }
        if p.is_dir() {
            files(&p, out);
        } else if ["rs", "md", "toml", "yml", "yaml"].iter().any(|x| name.ends_with(&format!(".{x}"))) {
            out.push(p);
        }
    }
}

#[test]
fn no_internal_references() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut all = Vec::new();
    files(&root, &mut all);
    // Built from parts so this file does not match itself.
    let prefixes = ["DEC", "SPEC", "REP", "TRES", "BUG", "FUNC", "REQ"];
    let phrases = [["to be", " confirmed"].concat(), ["agent", " decision"].concat(), ["Werk", "statt"].concat()];
    let mut hits = Vec::new();
    for f in &all {
        let text = std::fs::read_to_string(f).unwrap_or_default();
        for (n, line) in text.lines().enumerate() {
            let numbered = prefixes.iter().any(|p| {
                line.match_indices(&format!("{p}-")).any(|(i, m)| {
                    let before_ok = i == 0 || !line.as_bytes()[i - 1].is_ascii_alphanumeric();
                    let digits = line[i + m.len()..].chars().take(3).filter(|c| c.is_ascii_digit()).count();
                    before_ok && digits == 3
                })
            });
            if numbered || phrases.iter().any(|p| line.contains(p.as_str())) {
                hits.push(format!("{}:{}: {}", f.display(), n + 1, line.trim()));
            }
        }
    }
    assert!(hits.is_empty(), "internal references in the public repository:\n{}", hits.join("\n"));
}
