//! Which volume capabilities the driver takes, and its node-side guards
//! (H-17).

use super::*;
use pb::volume_capability::{AccessMode, BlockVolume, MountVolume};

fn cap(mode: Mode, block: bool) -> pb::VolumeCapability {
    pb::VolumeCapability {
        access_mode: Some(AccessMode { mode: mode as i32 }),
        access_type: Some(match block {
            true => AccessType::Block(BlockVolume {}),
            false => AccessType::Mount(MountVolume::default()),
        }),
    }
}

#[test]
fn single_node_modes_take_either_access_type() {
    for mode in [
        Mode::SingleNodeWriter,
        Mode::SingleNodeSingleWriter,
        Mode::SingleNodeMultiWriter,
    ] {
        for block in [false, true] {
            assert!(supported(&cap(mode, block)).is_ok(), "{:?} {}", mode, block);
            assert!(!multi_node(&cap(mode, block)));
        }
    }
}

/// Several nodes at once: a raw device only, never a mounted filesystem.
#[test]
fn many_nodes_only_for_raw_block() {
    let rwx = cap(Mode::MultiNodeMultiWriter, true);
    assert!(supported(&rwx).is_ok());
    assert!(multi_node(&rwx));
    let err = supported(&cap(Mode::MultiNodeMultiWriter, false)).unwrap_err();
    assert!(err.contains("raw block"), "{}", err);
    for mode in [Mode::MultiNodeReaderOnly, Mode::MultiNodeSingleWriter] {
        assert!(supported(&cap(mode, true)).is_err(), "{:?}", mode);
    }
}

/// H-17: `mount` and `umount` get `--` before their paths, so a source or
/// target starting with `-` is never taken for an option.
#[test]
fn h17_mount_paths_come_after_dashdash() {
    assert_eq!(
        mount_args(Some("ext4"), "noatime", "/dev/nvme1n1", "-o/x"),
        ["-t", "ext4", "-o", "noatime", "--", "/dev/nvme1n1", "-o/x"]
    );
    assert_eq!(
        mount_args(Some("xfs"), "", "/dev/nvme1n1", "/stage"),
        ["-t", "xfs", "--", "/dev/nvme1n1", "/stage"]
    );
    assert_eq!(
        mount_args(None, "bind,ro", "/stage", "/pod"),
        ["-o", "bind,ro", "--", "/stage", "/pod"]
    );
    assert_eq!(umount_args("-l"), ["--", "-l"]);
}

/// H-17: a stage (or unstage) of a volume waits for one of the same volume
/// under way; another volume's doesn't.
#[tokio::test]
async fn h17_stages_of_one_volume_take_turns() {
    let locks = VolumeLocks::default();
    let held = locks.lock("pvc-a").await;
    let same = tokio::time::timeout(Duration::from_millis(100), locks.lock("pvc-a")).await;
    assert!(same.is_err(), "the same volume waits");
    let other = tokio::time::timeout(Duration::from_millis(100), locks.lock("pvc-b")).await;
    assert!(other.is_ok(), "another volume doesn't");
    drop(held);
    let after = tokio::time::timeout(Duration::from_millis(100), locks.lock("pvc-a")).await;
    assert!(after.is_ok(), "and goes once the first is done");
}

/// H-17: the driver's socket is its owner's only (0600), whatever the
/// umask.
#[tokio::test]
async fn h17_the_socket_is_owner_only() {
    use std::os::unix::fs::PermissionsExt;
    let dir = std::env::temp_dir().join(format!("raidish-csi-test-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("csi.sock");
    let path = path.to_str().unwrap();
    let _l = bind_socket(path).unwrap();
    let mode = std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o600, "{:o}", mode);
    assert!(
        tokio::net::UnixStream::connect(path).await.is_ok(),
        "and it's served there"
    );
    std::fs::remove_dir_all(&dir).unwrap();
}

/// H-17: a node still has a volume while its agent lists it at all, the
/// proxied export of a shared volume included; a node whose agent didn't
/// answer is unknown.
#[test]
fn h17_a_detached_node_is_done_once_its_agent_lets_go() {
    use crate::api_types::{AgentStatus, Attach, RunningVolume};
    let status = |node: &str, vols: &[(&str, bool)]| AgentStatus {
        node: node.parse().unwrap(),
        volumes: vols
            .iter()
            .map(|(n, proxied)| RunningVolume {
                name: crate::types::DatasetName::user(n).unwrap(),
                transport: Transport::Nvme,
                attach: Attach::Exported,
                proxied: *proxied,
            })
            .collect(),
        vm_errors: Default::default(),
        drain: None,
    };
    let all = [
        status("node-0", &[("disk", false)]),
        status("node-1", &[("disk", true)]),
        status("node-2", &[("other", false)]),
    ];
    assert_eq!(
        still_on(&all, "node-1".parse().unwrap(), "disk"),
        Some(true),
        "proxied"
    );
    assert_eq!(
        still_on(&all, "node-0".parse().unwrap(), "disk"),
        Some(true),
        "written"
    );
    assert_eq!(
        still_on(&all, "node-2".parse().unwrap(), "disk"),
        Some(false)
    );
    assert_eq!(still_on(&all, "node-3".parse().unwrap(), "disk"), None);
}

/// H-17 (review): unpublishing stops a volume only from its last node, as
/// read at each try: one published (or attached) to another node
/// meanwhile stays enabled.
#[test]
fn h17_unpublish_stops_a_volume_only_from_its_last_node() {
    use crate::inode::DatasetProps;
    let on = |nodes: &[&str]| DatasetProps {
        nodes: nodes.iter().map(|n| n.parse().unwrap()).collect(),
        automount: Some(Transport::Nvme),
        enabled: true,
        ..Default::default()
    };
    let att = |ns: &[&str]| ns.iter().map(|n| n.parse().unwrap()).collect::<Vec<_>>();
    let plan = |props: &DatasetProps, attached: &[crate::types::NodeId], node: &str| {
        unpublish_plan(props, attached, Some(node.parse().unwrap()))
    };
    // Its one node: stopped.
    assert_eq!(
        plan(&on(&["node-1"]), &[], "node-1"),
        Unpublish {
            shared: false,
            disable: true
        }
    );
    // Published to node-2 meanwhile: left alone.
    assert_eq!(
        plan(&on(&["node-2"]), &[], "node-1"),
        Unpublish {
            shared: false,
            disable: false
        }
    );
    // Attached to node-2 too meanwhile: detached from node-1 only.
    assert_eq!(
        plan(&on(&["node-1"]), &att(&["node-1", "node-2"]), "node-1"),
        Unpublish {
            shared: true,
            disable: false
        }
    );
    // Its last attached node: detached and stopped.
    assert_eq!(
        plan(&on(&["node-1"]), &att(&["node-1"]), "node-1"),
        Unpublish {
            shared: true,
            disable: true
        }
    );
    // From any node (no node id): stopped, not attached anywhere.
    assert_eq!(
        unpublish_plan(&on(&["node-1"]), &[], None),
        Unpublish {
            shared: false,
            disable: true
        }
    );
    // Stopped already: nothing to stop.
    let off = DatasetProps {
        enabled: false,
        ..on(&["node-1"])
    };
    assert_eq!(
        plan(&off, &[], "node-1"),
        Unpublish {
            shared: false,
            disable: false
        }
    );
}
