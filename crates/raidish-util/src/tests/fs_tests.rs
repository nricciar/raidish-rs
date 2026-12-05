use crate::fs::{tmp_beside, write_atomic};
use std::os::unix::fs::PermissionsExt;

/// H-32: one atomic write for every crate. Two files with the same stem
/// written at once don't share a temporary name (the CA's copy used
/// `with_extension("tmp")`: `node.crt` and `node.key` both `node.tmp`);
/// the mode is the one asked for, whatever the umask; the directory is
/// made; a failed write leaves nothing behind and the old file as it was.
#[test]
fn h32_writes_are_whole_with_their_mode_and_leave_nothing_on_failure() {
    let dir = tempfile::tempdir().unwrap();
    let crt = dir.path().join("sub/node.crt");
    let key = dir.path().join("sub/node.key");
    assert_ne!(tmp_beside(&crt), tmp_beside(&key));
    assert_ne!(tmp_beside(&crt), tmp_beside(&crt), "unique per call");
    assert_ne!(
        tmp_beside(&crt).with_extension(""),
        crt.with_extension(""),
        "not the stem's .tmp"
    );

    write_atomic(&crt, b"cert", 0o644).unwrap();
    write_atomic(&key, b"key", 0o600).unwrap();
    assert_eq!(std::fs::read(&crt).unwrap(), b"cert");
    let mode = |p: &std::path::Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
    assert_eq!((mode(&crt), mode(&key)), (0o644, 0o600));
    write_atomic(&key, b"key 2", 0o600).unwrap();
    assert_eq!(std::fs::read(&key).unwrap(), b"key 2");

    // Renaming over a directory fails: the temporary file goes with it.
    let blocked = dir.path().join("sub/blocked");
    std::fs::create_dir(&blocked).unwrap();
    std::fs::write(blocked.join("x"), b"").unwrap();
    assert!(write_atomic(&blocked, b"nope", 0o600).is_err());
    let left: Vec<String> = std::fs::read_dir(dir.path().join("sub"))
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert!(!left.iter().any(|n| n.ends_with(".tmp")), "{:?}", left);

    // What a crash mid-write leaves is found by `remove_tmps`, and only
    // that path's.
    let (a, b) = (tmp_beside(&key), tmp_beside(&crt));
    std::fs::write(&a, b"half").unwrap();
    std::fs::write(&b, b"half").unwrap();
    crate::fs::remove_tmps(&key);
    assert!(!a.exists() && b.exists());
}

#[test]
fn h32_the_host_name_is_found() {
    let h = crate::host::hostname().expect("a host name");
    assert!(!h.is_empty() && h == h.trim());
}
