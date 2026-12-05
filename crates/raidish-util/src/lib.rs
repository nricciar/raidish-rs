//! Small helpers several RAIDish crates share, kept out of the crates that
//! do the real work so that using them pulls nothing else in: an XML
//! element tree (`xml`, for libvirt domains and S3 bodies), running helper
//! programs (`proc`, for virsh, the CSI node's mkfs/blkid), writing a file
//! atomically (`fs`) and the host name (`host`).

#[cfg(unix)]
pub mod fs;
pub mod host;
pub mod proc;
pub mod xml;

#[cfg(all(test, unix))]
#[path = "tests/fs_tests.rs"]
mod fs_tests;

#[cfg(test)]
#[path = "tests/logging_tests.rs"]
mod logging_tests;
