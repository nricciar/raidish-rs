//! H-32: the libraries log through `tracing`, never straight to stdout or
//! stderr, so a server's log has one format and `RUST_LOG` filters it.

use std::path::{Path, PathBuf};

fn sources(dir: &Path, out: &mut Vec<PathBuf>) {
    for e in std::fs::read_dir(dir).unwrap() {
        let p = e.unwrap().path();
        let name = p.file_name().unwrap().to_string_lossy().into_owned();
        if p.is_dir() {
            // Tests may print what they like.
            if name != "tests" {
                sources(&p, out);
            }
        } else if name.ends_with(".rs")
            && !name.ends_with("_tests.rs")
            && name != "testing.rs"
            && name != "test_util.rs"
        {
            out.push(p);
        }
    }
}

#[test]
fn h32_libraries_log_through_tracing() {
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let mut files = Vec::new();
    for c in std::fs::read_dir(crates).unwrap() {
        let src = c.unwrap().path().join("src");
        if src.is_dir() {
            sources(&src, &mut files);
        }
    }
    assert!(files.len() > 50, "found only {} sources", files.len());
    let mut printing = Vec::new();
    for f in &files {
        let text = std::fs::read_to_string(f).unwrap();
        for (n, line) in text.lines().enumerate() {
            let code = line.split("//").next().unwrap();
            if code.contains("println!(") || code.contains("print!(") {
                printing.push(format!("{}:{}", f.display(), n + 1));
            }
        }
    }
    assert!(
        printing.is_empty(),
        "printing, not logging: {:#?}",
        printing
    );
}
