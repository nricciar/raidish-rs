//! Writing a file whole or not at all (H-32: the one copy of it).

use std::io::Write;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

/// A temporary name beside `path`, unique to this process and call:
/// `<name>.<pid>.<n>.tmp`. Never `with_extension`: `node.crt` and
/// `node.key` written at once would share `node.tmp`.
pub fn tmp_beside(path: &Path) -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    let mut s = path.as_os_str().to_owned();
    s.push(format!(".{}.{}.tmp", std::process::id(), n));
    PathBuf::from(s)
}

/// Replace `path` with `bytes`, whole or not at all, and durably: written
/// to a temporary file beside it (with `mode` from the start, whatever the
/// umask), fsynced, renamed over it, and its directory fsynced (else the
/// rename itself may not survive a crash). Its directory is made if need
/// be. On failure the temporary file is gone and `path` is as it was.
pub fn write_atomic(path: &Path, bytes: &[u8], mode: u32) -> std::io::Result<()> {
    if let Some(dir) = parent(path) {
        std::fs::create_dir_all(dir)?;
    }
    let tmp = tmp_beside(path);
    let written = (|| {
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(mode)
            .open(&tmp)?;
        // `mode` as given, not as the umask left it, and synced with the
        // data.
        f.set_permissions(std::fs::Permissions::from_mode(mode))?;
        f.write_all(bytes)?;
        f.sync_all()?;
        drop(f);
        std::fs::rename(&tmp, path)
    })();
    if written.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    written?;
    sync_dir(path)
}

/// Remove what writes of `path` that never finished (a crash) left
/// beside it: its temporary files from [`tmp_beside`]. Only while nothing
/// else writes `path`: at startup, say.
pub fn remove_tmps(path: &Path) {
    let (Some(name), Ok(entries)) = (
        path.file_name()
            .map(|n| n.to_string_lossy().into_owned() + "."),
        std::fs::read_dir(parent(path).unwrap_or(Path::new("."))),
    ) else {
        return;
    };
    for e in entries.filter_map(|e| e.ok()) {
        let n = e.file_name().to_string_lossy().into_owned();
        if n.starts_with(&name) && n.ends_with(".tmp") {
            let _ = std::fs::remove_file(e.path());
        }
    }
}

/// Fsync the directory `path` is in, so a rename into it survives a crash.
pub fn sync_dir(path: &Path) -> std::io::Result<()> {
    std::fs::File::open(parent(path).unwrap_or(Path::new(".")))?.sync_all()
}

fn parent(path: &Path) -> Option<&Path> {
    path.parent().filter(|d| !d.as_os_str().is_empty())
}
