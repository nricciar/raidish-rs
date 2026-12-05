use super::*;
use crate::role::CommitterFs;
use crate::vdev::Pool;
use std::path::PathBuf;
use tempfile::NamedTempFile;
use tokio::fs::File;

/// Helper to create a 100MB temporary file for testing
async fn create_test_disk_file() -> (NamedTempFile, PathBuf) {
    let temp_file = NamedTempFile::new().expect("Failed to create temp file");
    let path = temp_file.path().to_path_buf();

    // Allocate 100MB (similar to fallocate)
    let size = 100 * 1024 * 1024; // 100MB
    let file = File::create(&path).await.expect("Failed to open temp file");

    // Write zeros to allocate space
    file.set_len(size).await.expect("Failed to set file length");
    file.sync_all().await.expect("Failed to sync file");

    (temp_file, path)
}

/// Helper to create a test RaidZ array with 5 disks
async fn create_test_fs() -> (CommitterFs<Pool>, Vec<NamedTempFile>) {
    let mut temp_files = Vec::new();
    let mut paths = Vec::new();

    for _ in 0..5 {
        let (temp_file, path) = create_test_disk_file().await;
        temp_files.push(temp_file);
        paths.push(path);
    }

    let p: Vec<&str> = paths.iter().map(|p| p.to_str().unwrap()).collect();
    let disks = std::sync::Arc::new(crate::disks::DiskSet::new(&p).await);
    let raidz = crate::vdev::Pool::raidz(disks, 2);

    let total_blocks = (100 * 1024 * 1024) / BLOCK_SIZE;

    let _ = FileSystem::format(raidz, total_blocks as u64)
        .await
        .unwrap();

    let p: Vec<&str> = paths.iter().map(|p| p.to_str().unwrap()).collect();
    let disks = std::sync::Arc::new(crate::disks::DiskSet::new(&p).await);
    let raidz = crate::vdev::Pool::raidz(disks, 2);

    let fs = FileSystem::load(raidz).await.unwrap();

    (fs, temp_files)
}

#[tokio::test]
async fn test_multiple_files_in_directory() {
    let (fs, _temp_files) = create_test_fs().await;

    // Create a directory
    fs.mkdir(Path::new("/files")).await.unwrap();

    // Write multiple files
    for i in 0..5 {
        let path = PathBuf::from(format!("/files/file{}.txt", i));
        let data = format!("Content of file {}", i);
        fs.write_file(&path, data.as_bytes()).await.unwrap();
    }

    // Verify all files can be read back
    for i in 0..5 {
        let path = PathBuf::from(format!("/files/file{}.txt", i));
        let data = fs.read_file(&path).await.unwrap();
        let expected = format!("Content of file {}", i);
        assert_eq!(data, expected.as_bytes());
    }
}

#[tokio::test]
async fn test_nested_directory_creation() {
    let (fs, _temp_files) = create_test_fs().await;

    // Create nested directories one at a time
    let paths = vec!["/level1", "/level1/level2", "/level1/level2/level3"];

    for path in paths {
        fs.mkdir(Path::new(path)).await.unwrap();
    }

    // Create a file in the deepest directory
    let file_path = Path::new("/level1/level2/level3/deep.txt");
    fs.write_file(file_path, b"Deep content").await.unwrap();

    // Verify file is readable
    let data = fs.read_file(file_path).await.unwrap();
    assert_eq!(data, b"Deep content");
}

#[test]
fn uberblocks_validate_what_they_claim() {
    use crate::types::Txg;
    let good = Uberblock {
        magic: UBERBLOCK_MAGIC,
        version: UBERBLOCK_VERSION,
        txg: Txg::from_raw(7),
        timestamp: 0,
        objects: crate::object::TreeRoot {
            ptr: None,
            levels: 0,
        },
        degraded: Vec::new(),
        next_object: 10,
        datasets: FileId::from_raw(2),
    };
    assert!(good.validate(Txg::from_raw(7)).is_ok());
    // Written in another TXG's label than it says.
    assert!(good.validate(Txg::from_raw(8)).is_err());
    let bad = [
        Uberblock {
            magic: 0,
            ..good.clone()
        },
        Uberblock {
            version: 0,
            ..good.clone()
        },
        Uberblock {
            datasets: FileId::from_raw(0),
            ..good.clone()
        },
        Uberblock {
            next_object: 2,
            ..good.clone()
        },
    ];
    for b in bad {
        assert!(b.validate(Txg::from_raw(7)).is_err(), "{:?}", b);
    }
}

/// A label's TXG is covered by its checksum: a flipped bit there is
/// caught, not taken for an older or newer copy.
#[test]
fn label_checksum_covers_the_txg() {
    use crate::types::Txg;
    let payload = b"space map".to_vec();
    let header = BlockHeader {
        magic: LABEL_MAGIC,
        txg: Txg::from_raw(12),
        checksum: label_checksum(Txg::from_raw(12), &payload),
        payload_len: payload.len() as u32,
    };
    let mut buf = vec![0u8; BLOCK_SIZE];
    let hb = bincode::serialize(&header).unwrap();
    buf[..hb.len()].copy_from_slice(&hb);
    buf[BLOCK_HEADER_SIZE..BLOCK_HEADER_SIZE + payload.len()].copy_from_slice(&payload);
    assert_eq!(
        parse_label(&buf).unwrap(),
        (Txg::from_raw(12), payload.len())
    );
    let flipped = BlockHeader {
        txg: Txg::from_raw(12 ^ 1 << 3),
        ..header
    };
    let hb = bincode::serialize(&flipped).unwrap();
    buf[..hb.len()].copy_from_slice(&hb);
    assert!(matches!(
        parse_label(&buf),
        Err(FileSystemError::ChecksumMismatch)
    ));
}

/// No pool value exists without a superblock and an uberblock (I-8): a
/// blank pool, and one whose uberblock ring is gone (a format that never
/// wrote one), fail to load, read-only too, rather than coming back
/// half-loaded.
#[tokio::test]
async fn a_pool_without_an_uberblock_does_not_load() {
    use crate::test_util::TestPool;
    let pool = TestPool::new().await;
    assert!(matches!(
        FileSystem::load(pool.dev().await).await,
        Err(FileSystemError::NotFormatted)
    ));

    let header = pool.format().await.header;
    let dev = pool.dev().await;
    let zero = [0u8; BLOCK_SIZE];
    for i in 0..header.uberblock_blocks() {
        dev.write_block(header.uberblock_start + i, &zero)
            .await
            .unwrap();
    }
    dev.flush().await.unwrap();
    assert!(read_superblock_of(&dev).await.is_some(), "superblock kept");
    assert!(matches!(
        FileSystem::load(dev).await,
        Err(FileSystemError::NotFormatted)
    ));
    assert!(matches!(
        FileSystem::load_readonly(pool.dev().await).await,
        Err(FileSystemError::NotFormatted)
    ));
}

/// H-8: a file writer dropped without `finish` or `abort` (its caller gone
/// mid-upload) gives back the records it wrote. They used to stay
/// allocated, and the next commit recorded them so.
#[tokio::test]
async fn a_dropped_file_writer_gives_its_space_back() {
    let pool = crate::test_util::TestPool::new().await;
    let fs = pool.format().await;
    fs.commit_txg().await.unwrap();
    let before = fs.allocatable_blocks().await;
    {
        let mut w = fs
            .file_writer(std::path::Path::new("/big"), None)
            .await
            .unwrap();
        w.write(&vec![7u8; 1 << 20]).await.unwrap();
        assert!(
            fs.allocatable_blocks().await < before,
            "nothing written yet"
        );
    }
    assert_eq!(fs.allocatable_blocks().await, before);
    fs.commit_txg().await.unwrap();
    assert!(fs.find_orphaned_blocks().await.unwrap().is_empty());
}

/// H-31: the pool's errors are `std::error::Error`s whose causes can be
/// walked: a disk's I/O error under a RAID-Z error under a filesystem one.
#[test]
fn h31_errors_chain_to_their_cause() {
    use std::error::Error;
    let io = std::io::Error::other("platter fell off");
    let e =
        FileSystemError::RaidZError(crate::raidz::RaidZError::DiskError(DiskError::IoError(io)));
    let mut chain = vec![e.to_string()];
    let mut cause = e.source();
    while let Some(c) = cause {
        chain.push(c.to_string());
        cause = c.source();
    }
    assert_eq!(chain.len(), 4, "{:?}", chain);
    assert_eq!(chain[3], "platter fell off");
    assert!(FileSystemError::FileNotFound.source().is_none());
    // Usable where any error is: boxed, with `?`.
    let boxed: Box<dyn Error + Send + Sync> = FileSystemError::NotFormatted.into();
    assert_eq!(boxed.to_string(), "Not formatted");
}

/// H-9: a pool's members are sized from those that answer: one offline
/// doesn't fail it (and with none answering, it fails).
#[tokio::test]
async fn h9_capacity_is_found_with_a_member_offline() {
    use crate::coords::PoolDiskIdx;
    use crate::disks::DISK_LABEL_BLOCKS;
    let (_a, a) = create_test_disk_file().await;
    let (_b, b) = create_test_disk_file().await;
    let gone = a.with_extension("missing");
    let p = [
        a.to_str().unwrap(),
        b.to_str().unwrap(),
        gone.to_str().unwrap(),
    ];
    let disks = crate::disks::DiskSet::new(&p).await;
    let all: Vec<PoolDiskIdx> = PoolDiskIdx::all(3).collect();
    let want = (100 * 1024 * 1024 / BLOCK_SIZE) as u64 - DISK_LABEL_BLOCKS;
    assert_eq!(disks.shard_capacity(&all).await.unwrap(), want);
    assert!(disks.shard_capacity(&all[2..]).await.is_err());
}

/// O1: `format` writes over blank disks, but an existing pool only when the
/// operator names its guid.
#[tokio::test]
async fn format_refuses_an_existing_pool_unless_named() {
    let pool = crate::test_util::TestPool::new().await;
    crate::fs::check_format_target(&pool.dev().await, None)
        .await
        .expect("blank disks may be formatted");

    let guid = pool.format().await.superblock().pool_guid;
    let dev = pool.dev().await;
    let e = crate::fs::check_format_target(&dev, None)
        .await
        .expect_err("an existing pool is refused");
    assert!(e.contains(&format!("--destroy-pool {:016x}", guid)), "{e}");
    assert!(
        crate::fs::check_format_target(&dev, Some(guid ^ 1))
            .await
            .is_err(),
        "another pool's guid doesn't count"
    );
    crate::fs::check_format_target(&dev, Some(guid))
        .await
        .expect("named by its guid");
}
