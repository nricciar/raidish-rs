//! The disk server's fence barrier (`api::sync_fence`) over an
//! in-process Raft cluster (`raidish_cluster::testing`).

use crate::cluster::lease::{HeldLease, LeaseClient};
use crate::cluster::state::POOL;
use crate::test_util::wait_until;
use raidish_cluster::testing::{TestNode, free_port, leader_of, start_node, stop_node, urls};
use std::sync::Arc;
use std::time::Duration;

/// R1b / R2b: a linearizable read, from the leader or a follower, has
/// everything committed before it; a disk server's fence becomes ready
/// from one (learning the pool epoch); and with no quorum there's no
/// read, so a fence that starts then stays `Starting`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn linearizable_reads_and_the_fence_barrier() {
    use crate::fence::{Ready, ServerFence};
    let dir = tempfile::tempdir().unwrap();
    let ports = [free_port(), free_port(), free_port()];
    let pool = urls(&ports);
    let nodes = vec![
        start_node("n1", &pool, ports[0], dir.path()).await,
        start_node("n2", &pool, ports[1], dir.path()).await,
        start_node("n3", &pool, ports[2], dir.path()).await,
    ];
    let all: Vec<&TestNode> = nodes.iter().collect();
    assert!(wait_until(10, || leader_of(&all).is_some()).await);
    let client = LeaseClient::new(vec![nodes[0].url.clone()]);
    let held = HeldLease::acquire(client, POOL, crate::types::Holder::default())
        .await
        .unwrap();
    let t = Duration::from_secs(5);
    for n in &nodes {
        let state = n.cluster.linearizable_state(t).await.unwrap();
        assert_eq!(state.pool_epoch(), held.epoch, "on {}", n.cluster.name);
        let fence = Arc::new(ServerFence::default());
        assert_eq!(fence.readiness(), Ready::Starting);
        fence.mark_unmapped();
        tokio::time::timeout(t, crate::api::sync_fence(n.cluster.clone(), fence.clone()))
            .await
            .unwrap();
        assert_eq!(fence.readiness(), Ready::Ready);
        assert_eq!(fence.pool_floor(), held.epoch);
    }

    // Quorum lost: a lone node has no linearizable read.
    stop_node(&nodes[1]).await;
    stop_node(&nodes[2]).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(
        nodes[0]
            .cluster
            .linearizable_state(Duration::from_secs(2))
            .await
            .is_err()
    );
    let fence = Arc::new(ServerFence::default());
    fence.mark_unmapped();
    let r = tokio::time::timeout(
        Duration::from_secs(3),
        crate::api::sync_fence(nodes[0].cluster.clone(), fence.clone()),
    )
    .await;
    assert!(r.is_err(), "the barrier passed with no quorum");
    assert_eq!(fence.readiness(), Ready::Starting);
    stop_node(&nodes[0]).await;
}
