//! This machine's host name (H-32: the one copy of the lookup).

/// The host name: `/etc/hostname`, else the kernel's (what `gethostname`
/// says), else `$HOSTNAME`. None if none says anything.
pub fn hostname() -> Option<String> {
    let read = |p: &str| std::fs::read_to_string(p).ok();
    read("/etc/hostname")
        .or_else(|| read("/proc/sys/kernel/hostname"))
        .or_else(|| std::env::var("HOSTNAME").ok())
        .map(|h| h.trim().to_string())
        .filter(|h| !h.is_empty())
}
