//! An in-process Raft cluster for tests (here, and with `testutil` in the
//! crates above): nodes serving their Raft and lease routes on local
//! ports, each with its own disk-server fence.

use crate::Cluster;
use raidish_core::fence::ServerFence;
use std::sync::Arc;

/// Pool URLs for nodes on `ports`: node `i`'s disk `i`.
pub fn urls(ports: &[u16]) -> Vec<String> {
    ports
        .iter()
        .enumerate()
        .map(|(i, p)| format!("http://127.0.0.1:{}/api/v1/disks/{}", p, i))
        .collect()
}

/// One node of the cluster: its Raft member, its disk-server fence, and
/// what stops its routes.
pub struct TestNode {
    pub cluster: Arc<Cluster>,
    pub floor: Arc<ServerFence>,
    pub shutdown: Arc<tokio::sync::Notify>,
    pub url: String,
}

pub use raidish_auth::testing::free_port;

/// Start a node whose pool config is `paths` (every node gets the same
/// URLs; each finds itself by port).
pub async fn start_node(
    name: &str,
    paths: &[String],
    port: u16,
    dir: &std::path::Path,
) -> TestNode {
    let floor = Arc::new(ServerFence::default());
    let members =
        crate::members::derive(paths, "test", |b| crate::members::is_local_base(b, port)).unwrap();
    let cluster = Cluster::start(name, members, dir.join(name), floor.clone())
        .await
        .unwrap();
    let shutdown = Arc::new(tokio::sync::Notify::new());
    let stop = shutdown.clone();
    raidish_auth::testing::spawn_on(
        port,
        None,
        raidish_auth::http::finish(
            crate::routes::router(cluster.clone()),
            raidish_auth::auth::AuthState(None),
        ),
        async move { stop.notified().await },
    )
    .await
    .unwrap();
    TestNode {
        cluster,
        floor,
        shutdown,
        url: format!("http://127.0.0.1:{}", port),
    }
}

/// Stop `node`'s routes and its Raft member.
pub async fn stop_node(node: &TestNode) {
    node.shutdown.notify_one();
    let _ = node.cluster.raft.shutdown().await;
}

/// The name of the node `nodes` agree leads, if any.
pub fn leader_of(nodes: &[&TestNode]) -> Option<String> {
    nodes
        .iter()
        .find_map(|n| n.cluster.raft.metrics().borrow().current_leader)
        .and_then(|id| {
            nodes
                .iter()
                .find(|n| n.cluster.members.me == id)
                .map(|n| n.cluster.name.clone())
        })
}
