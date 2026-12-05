use super::*;
use crate::test_util::TestPool;
use std::path::Path;

fn content(seed: u8, len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| ((i / 7) as u8).wrapping_mul(29).wrapping_add(seed))
        .collect()
}

/// Enough objects to need several table records (and a table indirect
/// level), all readable after a reload, and fsck clean.
#[tokio::test]
async fn object_table_grows_past_one_record() {
    let pool = TestPool::new().await;
    let fs = pool.format().await;
    assert_eq!(fs.objects.levels(), 0);
    fs.mkdir(Path::new("/d")).await.unwrap();
    let n = 3 * DNODES_PER_LEAF as usize;
    for i in 0..n {
        let p = format!("/d/f{i}");
        fs.write_file(Path::new(&p), &content(i as u8, 100 + i))
            .await
            .unwrap();
    }
    assert!(fs.objects.levels() >= 1);
    drop(fs);

    let fs = pool.load().await;
    assert_eq!(fs.ls(Path::new("/d")).await.unwrap().files.len(), n);
    for i in [0, n / 2, n - 1] {
        let p = format!("/d/f{i}");
        assert_eq!(
            fs.read_file(Path::new(&p)).await.unwrap(),
            content(i as u8, 100 + i)
        );
    }
    let report = fs.fsck().await.unwrap();
    assert!(report.is_clean(), "{}", report);
}

#[tokio::test]
async fn replacing_a_file_keeps_its_object_number() {
    let pool = TestPool::new().await;
    let fs = pool.format().await;
    let id = fs.write_file(Path::new("/f"), b"one").await.unwrap();
    let again = fs
        .write_file(Path::new("/f"), &content(1, 500_000))
        .await
        .unwrap();
    assert_eq!(id, again);
    let (_, d) = fs.stat_file(Path::new("/f")).await.unwrap();
    assert_eq!(d.size, 500_000);
    assert_eq!(
        fs.read_file(Path::new("/f")).await.unwrap(),
        content(1, 500_000)
    );
    // Replacing a directory's contents never touches the directory.
    let root_before = fs.read_dnode(fs.root_dir()).await.unwrap();
    fs.write_file(Path::new("/f"), b"three").await.unwrap();
    assert_eq!(fs.read_dnode(fs.root_dir()).await.unwrap(), root_before);
}

/// One record needs no indirect block: the root points at it.
#[tokio::test]
async fn small_files_have_no_indirect_block() {
    let pool = TestPool::new().await;
    let fs = pool.format().await;
    fs.write_file(Path::new("/small"), b"vm config")
        .await
        .unwrap();
    let (_, d) = fs.stat_file(Path::new("/small")).await.unwrap();
    assert_eq!(d.tree.levels, 0);
    assert_eq!(fs.tree_extents(&d.tree).await.unwrap().len(), 1);
    let big = content(2, 3 * fs.file_blksz() as usize + 5);
    fs.write_file(Path::new("/big"), &big).await.unwrap();
    let (_, d) = fs.stat_file(Path::new("/big")).await.unwrap();
    assert_eq!(d.tree.levels, 1);
    assert_eq!(fs.read_file(Path::new("/big")).await.unwrap(), big);
    // An empty file takes nothing.
    fs.write_file(Path::new("/empty"), b"").await.unwrap();
    let (_, d) = fs.stat_file(Path::new("/empty")).await.unwrap();
    assert!(d.tree.ptr.is_none());
    assert!(fs.read_file(Path::new("/empty")).await.unwrap().is_empty());
}

#[tokio::test]
async fn deleting_a_directory_needs_it_empty() {
    let pool = TestPool::new().await;
    let fs = pool.format().await;
    fs.mkdir(Path::new("/d")).await.unwrap();
    fs.write_file(Path::new("/d/f"), b"x").await.unwrap();
    assert!(fs.delete(Path::new("/d")).await.is_err());
    fs.delete(Path::new("/d/f")).await.unwrap();
    fs.delete(Path::new("/d")).await.unwrap();
    assert!(fs.ls(Path::new("")).await.unwrap().files.is_empty());
    let report = fs.fsck().await.unwrap();
    assert!(report.is_clean(), "{}", report);
    assert!(fs.find_orphaned_blocks().await.unwrap().is_empty());
}

/// fsck reports an object nothing links to, and an entry for an object
/// that doesn't exist.
#[tokio::test]
async fn fsck_reports_namespace_damage() {
    let pool = TestPool::new().await;
    let fs = pool.format().await;
    fs.write_file(Path::new("/f"), b"x").await.unwrap();
    {
        let mut tx = fs.begin_tx().await;
        let stray = fs.alloc_object();
        fs.write_dnode(&mut tx, stray, Some(Dnode::file(fs.file_blksz())))
            .await
            .unwrap();
        fs.commit_locked(&mut tx).await.unwrap();
    }
    let report = fs.fsck().await.unwrap();
    assert!(!report.is_clean());
    assert!(
        report.errors.iter().any(|e| e.contains("isn't linked")),
        "{}",
        report
    );

    let pool = TestPool::new().await;
    let fs = pool.format().await;
    fs.write_file(Path::new("/f"), b"x").await.unwrap();
    {
        let mut tx = fs.begin_tx().await;
        let (id, _) = fs.stat(Path::new("/f")).await.unwrap();
        fs.write_dnode(&mut tx, id, None).await.unwrap();
        fs.commit_locked(&mut tx).await.unwrap();
    }
    let report = fs.fsck().await.unwrap();
    assert!(
        report.errors.iter().any(|e| e.contains("doesn't exist")),
        "{}",
        report
    );
}

/// Every change to an object bumps its change counter, which never goes
/// backwards (and survives a reload).
#[tokio::test]
async fn the_change_counter_goes_up_with_every_change() {
    let pool = TestPool::new().await;
    let fs = pool.format().await;
    let change = |d: &Dnode| d.change;
    let root0 = change(&fs.read_dnode(fs.root_dir()).await.unwrap());
    fs.write_file(Path::new("/f"), b"one").await.unwrap();
    let root1 = change(&fs.read_dnode(fs.root_dir()).await.unwrap());
    assert!(root1 > root0, "creating an entry changes the directory");
    let (id, d) = fs.stat(Path::new("/f")).await.unwrap();
    let f1 = change(&d);

    fs.write_file(Path::new("/f"), b"two").await.unwrap();
    let f2 = change(&fs.read_dnode(id).await.unwrap());
    assert!(f2 > f1, "contents");
    fs.set_attrs(
        Path::new("/f"),
        &SetAttrs {
            mode: Some(0o600),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let f3 = change(&fs.read_dnode(id).await.unwrap());
    assert!(f3 > f2, "attributes");
    // Replacing a file's contents doesn't change its directory.
    assert_eq!(change(&fs.read_dnode(fs.root_dir()).await.unwrap()), root1);
    drop(fs);

    let fs = pool.load().await;
    assert_eq!(change(&fs.read_dnode(id).await.unwrap()), f3);
    fs.rename(Path::new("/f"), Path::new("/g")).await.unwrap();
    assert!(change(&fs.read_dnode(id).await.unwrap()) > f3, "renamed");
}

/// H-9: an object table record whose length prefix is past its end (up
/// to u32::MAX, which would wrap a 32-bit add) is malformed, not a panic.
#[test]
fn h9_a_record_length_past_its_end_is_malformed() {
    for len in [u32::MAX, u32::MAX - 3, 100] {
        let mut buf = len.to_le_bytes().to_vec();
        buf.extend_from_slice(&[0u8; 16]);
        assert!(decode_leaf(&buf).is_err(), "{}", len);
    }
    let ok = encode_leaf(&[None, None]).unwrap();
    assert_eq!(decode_leaf(&ok).unwrap().len(), DNODES_PER_LEAF as usize);
}

/// H-9: a rename whose destination is deeper than the cycle check walks is
/// refused, not let through unchecked; one within it still moves.
#[tokio::test]
async fn h9_a_rename_too_deep_to_check_is_refused() {
    let pool = TestPool::new().await;
    let fs = pool.format().await;
    let attrs = SetAttrs::default();
    let moved = fs.mkdir(Path::new("/m")).await.unwrap();
    let mut at = fs.root_dir();
    let mut shallow = at;
    for i in 0..=MAX_DIR_DEPTH {
        at = fs
            .create_at(at, "d", ObjType::Directory, &attrs, None)
            .await
            .unwrap();
        if i == 10 {
            shallow = at;
        }
    }
    let root = fs.root_dir();
    let e = fs.rename_at(root, "m", at, "m").await.unwrap_err();
    assert!(e.to_string().contains("directories deep"), "{}", e);
    assert_eq!(fs.rename_at(root, "m", shallow, "m").await.unwrap(), moved);
}
