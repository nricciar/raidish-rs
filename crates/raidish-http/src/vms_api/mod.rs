//! VM management (see `crate::vm`), served by every `listen` node.
//!
//! Nothing here is remembered: what a VM is comes from its definition (see
//! `crate::vm_store`, through the committer),
//! where it runs from its anchor volume's lease, whether it should run from
//! the cluster state, and what it's doing from libvirt on that node, asked
//! each time.
//!
//! * `GET /api/v1/vms`: every VM, joined with its node's live state.
//! * `GET /api/v1/vms/<name>/definition`: its XML and change number.
//! * `PUT /api/v1/vms/<name>[?create=true][&change=N]` (the XML as the
//!   body): define or change it; checked as it's stored.
//! * `DELETE /api/v1/vms/<name>[?change=N]`: delete its definition (and
//!   stop it); its volumes stay.
//! * `POST /api/v1/vms/<name>/start` / `stop`: should (not) run; the node
//!   with its disks acts on it.
//! * `POST /api/v1/vms/<name>/move` (`{"node"}`): move its disks, and so the
//!   VM: migrated live if both nodes can (see `crate::agent`'s
//!   migrations), else shut down here and started there.
//! * `POST /api/v1/vms/<name>/<reboot|reset|restart|kill>`: on its node.
//!   `restart` shuts it down and lets it start again from the current
//!   XML; `kill` stops it at once (destroy).
//! * `GET /api/v1/vms/<name>/console` (websocket): its VNC console, RFB
//!   bytes in binary frames (what noVNC speaks). Any node: a node without
//!   the VM passes the connection on to the one with it.
//! * `GET /api/v1/vm/local`, `POST /api/v1/vm/local/<name>/<action>`: this
//!   node's libvirt, for the above.
//! * `POST /api/v1/vm/incoming/<name>` (nodes only): ready for VM `name`
//!   to migrate here? 409 until every one of its volumes is exported here
//!   (proxied to the node it runs on), then how to reach this node; 422 if
//!   it never will be (no VMs here).

use crate::api_error::ApiError;
pub use crate::api_types::{CheckView, FactsView, MoveTo, VmView};
use crate::cluster::{Cluster, LeaseOp};
use crate::committer::PoolAdmin;
use crate::committer::PutVm;
use crate::committer::dataset_resource;
use crate::events::{EventKind, Subject};
use crate::types::{NodeId, VmName};
use crate::vm::{VmRuntime, VmSpec};
use crate::vm_store::{DefSpec, VmDef};
use crate::volumes_api::VolumesState;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{FromRef, Path, State};
use axum::http::StatusCode as Status;
use axum::response::Response;
use axum::routing::{get, post};
use futures_util::{SinkExt, StreamExt};
use raidish_auth::http::{Json, Query};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

mod check;
mod console;
mod definitions;

use check::*;
use console::*;
use definitions::*;

/// This node's VM runtime, if it runs VMs.
pub struct VmsState {
    pub runtime: Option<Arc<VmRuntime>>,
    pub http: reqwest::Client,
    /// This node's facts (`crate::node_facts`).
    pub facts: crate::node_facts::FactsHandle,
}

impl VmsState {
    pub fn new(runtime: Option<Arc<VmRuntime>>, facts: crate::node_facts::FactsHandle) -> Self {
        VmsState {
            runtime,
            facts,
            http: crate::tls::http_client(Some(Duration::from_secs(5))).expect("http client"),
        }
    }
}

pub use crate::vm::LocalView;

/// The node holding VM `spec`'s anchor volume (where it runs, or would).
fn vm_node(cluster: &Cluster, spec: &VmSpec) -> Option<NodeId> {
    holder(cluster, spec.anchor()?)
}

fn holder(cluster: &Cluster, volume: &crate::types::DatasetName) -> Option<NodeId> {
    let now = crate::cluster::now_ms();
    cluster
        .lease_state(&dataset_resource(volume))
        .filter(|l| l.is_live(now))
        .and_then(|l| l.holder.node)
}

/// A node's base URL; None: this node.
fn peer_url(cluster: &Cluster, node: NodeId) -> Result<Option<String>, ApiError> {
    if node == cluster.members.me {
        return Ok(None);
    }
    cluster
        .members
        .peer_url(node)
        .map(|u| Some(u.to_string()))
        .ok_or_else(|| ApiError::new(Status::BAD_GATEWAY, format!("no address for {}", node)))
}

async fn local_view(
    st: &VmsState,
    cluster: &Cluster,
    agent: &crate::agent::AgentState,
) -> LocalView {
    let mut view = LocalView {
        node: cluster.name.clone(),
        enabled: st.runtime.is_some(),
        errors: agent.read().vm_errors.clone(),
        ..Default::default()
    };
    if let Some(rt) = &st.runtime {
        match rt.local_vms().await {
            Ok(vms) => view.vms = vms.into_iter().filter(|v| v.id.is_some()).collect(),
            Err(e) => view.error = Some(e),
        }
    }
    view
}

async fn local(
    _auth: crate::auth::CanRead,
    State(st): State<Arc<VmsState>>,
    State(cluster): State<Arc<Cluster>>,
    State(agent): State<crate::agent::AgentState>,
) -> Json<LocalView> {
    Json(local_view(&st, &cluster, &agent).await)
}

/// Do `action` to this node's domain `name` (`-` with `poke`).
async fn local_do(st: &VmsState, name: &str, action: &str) -> Result<(), ApiError> {
    let rt = st
        .runtime
        .as_ref()
        .ok_or_else(|| ApiError::new(Status::NOT_FOUND, "this node runs no VMs".to_string()))?;
    if action == "poke" {
        rt.poke();
        return Ok(());
    }
    let name = &vm(name)?;
    // Only a domain this node started (see `crate::vm::DomMeta::pool`).
    let ours = match (rt.ident(), rt.virsh.meta(name).await) {
        (Some(me), Ok(Some(m))) => me.owns(&m),
        (_, Err(e)) => return Err(ApiError::new(Status::SERVICE_UNAVAILABLE, e.to_string())),
        _ => false,
    };
    if !ours {
        return Err(ApiError::new(
            Status::NOT_FOUND,
            format!("no VM '{}' runs here", name),
        ));
    }
    let r = match action {
        "reboot" => rt.virsh.reboot(name).await,
        "reset" => rt.virsh.reset(name).await,
        // The agent shuts it down (destroying it after the timeout) and
        // starts it again from the current XML.
        "restart" => {
            rt.restart(name);
            Ok(())
        }
        "kill" => rt.virsh.destroy(name).await,
        a => return Err(ApiError::bad(format!("unknown action '{}'", a))),
    };
    rt.poke();
    r.map_err(ApiError::from)
}

async fn local_action(
    _auth: crate::auth::CanWrite,
    Path((name, action)): Path<(String, String)>,
    State(st): State<Arc<VmsState>>,
) -> Result<Json<()>, ApiError> {
    local_do(&st, &name, &action).await.map(Json)
}

/// Do `action` to `name` on `node`, here or there.
async fn on_node(
    st: &VmsState,
    cluster: &Cluster,
    node: NodeId,
    name: &str,
    action: &str,
) -> Result<(), ApiError> {
    let Some(base) = peer_url(cluster, node)? else {
        return local_do(st, name, action).await;
    };
    let resp = st
        .http
        .post(format!("{}/api/v1/vm/local/{}/{}", base, name, action))
        .send()
        .await
        .map_err(|e| ApiError::new(Status::BAD_GATEWAY, format!("{}: {}", node, e)))?;
    if resp.status().is_success() {
        return Ok(());
    }
    let code = Status::from_u16(resp.status().as_u16()).unwrap_or(Status::BAD_GATEWAY);
    Err(ApiError::new(code, resp.text().await.unwrap_or_default()))
}

async fn list(
    _auth: crate::auth::CanRead,
    State(st): State<Arc<VmsState>>,
    State(volumes): State<Arc<VolumesState>>,
    State(cluster): State<Arc<Cluster>>,
    State(agent): State<crate::agent::AgentState>,
) -> Result<Json<Vec<VmView>>, ApiError> {
    let (st, cluster) = (&*st, &*cluster);
    let specs = specs(&volumes).await?;
    let intent = cluster.status().state.vms;
    // Ask each node with a VM's disks once, all at once (H-32: one slow
    // node used to hold up every one after it).
    let nodes: std::collections::BTreeSet<NodeId> =
        specs.values().filter_map(|s| vm_node(cluster, s)).collect();
    let agent = &agent;
    let views: BTreeMap<NodeId, Result<LocalView, String>> =
        futures::future::join_all(nodes.into_iter().map(|node| async move {
            let view = match peer_url(cluster, node) {
                Ok(None) => Ok(local_view(st, cluster, agent).await),
                Ok(Some(base)) => {
                    async {
                        st.http
                            .get(format!("{}/api/v1/vm/local", base))
                            .send()
                            .await
                            .map_err(|e| e.to_string())?
                            .error_for_status()
                            .map_err(|e| e.to_string())?
                            .json::<LocalView>()
                            .await
                            .map_err(|e| e.to_string())
                    }
                    .await
                }
                Err(e) => Err(e.msg),
            };
            (node, view)
        }))
        .await
        .into_iter()
        .collect();
    let out = specs
        .into_values()
        .map(|spec| {
            let node = vm_node(cluster, &spec);
            let mut v = VmView {
                want_running: intent.contains_key(&spec.name),
                node,
                state: None,
                unreachable: None,
                restart_pending: false,
                vcpus: None,
                memory: None,
                cpu_s: None,
                console: false,
                start_error: None,
                spec,
            };
            match node.as_ref().and_then(|n| views.get(n)) {
                Some(Ok(view)) => {
                    if let Some(l) = view.vms.iter().find(|l| l.name == v.spec.name) {
                        v.state = Some(l.state.clone());
                        v.restart_pending = l.meta.change != v.spec.change;
                        v.vcpus = l.vcpus;
                        v.memory = l.memory;
                        v.cpu_s = l.cpu_s;
                        v.console = l.vnc_port.is_some();
                    }
                    v.start_error = view.errors.get(v.spec.name.as_str()).cloned().or_else(|| {
                        (!view.enabled && v.want_running)
                            .then(|| format!("{} runs no VMs (no `vm:` config)", view.node))
                    });
                    if let Some(e) = &view.error {
                        v.unreachable = Some(e.clone());
                    }
                }
                Some(Err(e)) => v.unreachable = Some(e.clone()),
                None => {}
            }
            v
        })
        .collect();
    Ok(Json(out))
}

/// Every VM definition, as the committer has them (one sharing a volume
/// with an earlier one is unusable, see `crate::vm::mark_conflicts`).
async fn specs(volumes: &VolumesState) -> Result<BTreeMap<VmName, VmSpec>, ApiError> {
    let mut specs: BTreeMap<VmName, VmSpec> = volumes
        .admin
        .vms()
        .await?
        .into_iter()
        .map(|(n, d)| (n, d.spec()))
        .collect();
    crate::vm::mark_conflicts(&mut specs);
    Ok(specs)
}

async fn spec(volumes: &VolumesState, name: &VmName) -> Result<VmSpec, ApiError> {
    specs(volumes)
        .await?
        .remove(name)
        .ok_or_else(|| ApiError::new(Status::NOT_FOUND, format!("no VM '{}'", name)))
}

/// A VM name from the URL (400 if it isn't one).
fn vm(name: &str) -> Result<VmName, ApiError> {
    VmName::try_from(name).map_err(|e| ApiError::bad(e.to_string()))
}

/// What the VM routes use.
#[derive(Clone)]
pub struct VmsCtx {
    pub vms: Arc<VmsState>,
    pub volumes: Arc<VolumesState>,
    pub cluster: Arc<Cluster>,
    pub agent: crate::agent::AgentState,
    pub events: crate::events::EventSink,
}

impl FromRef<VmsCtx> for Arc<VmsState> {
    fn from_ref(c: &VmsCtx) -> Self {
        c.vms.clone()
    }
}
impl FromRef<VmsCtx> for Arc<VolumesState> {
    fn from_ref(c: &VmsCtx) -> Self {
        c.volumes.clone()
    }
}
impl FromRef<VmsCtx> for Arc<Cluster> {
    fn from_ref(c: &VmsCtx) -> Self {
        c.cluster.clone()
    }
}
impl FromRef<VmsCtx> for crate::agent::AgentState {
    fn from_ref(c: &VmsCtx) -> Self {
        c.agent.clone()
    }
}
impl FromRef<VmsCtx> for crate::events::EventSink {
    fn from_ref(c: &VmsCtx) -> Self {
        c.events.clone()
    }
}

pub fn router(ctx: VmsCtx) -> axum::Router {
    axum::Router::new()
        .route("/api/v1/vm/incoming/{name}", post(incoming))
        .route("/api/v1/vm/check", post(check_here))
        .route("/api/v1/vms/{name}/check", get(check_route))
        .route("/api/v1/vm/probe/{node}", post(probe_now))
        .route("/api/v1/vm/cpu-baseline", get(cpu_baseline))
        .route("/api/v1/nodes/facts", get(nodes_facts))
        .route("/api/v1/vm/local", get(local))
        .route("/api/v1/vm/local/{name}/{action}", post(local_action))
        .route("/api/v1/vms", get(list))
        .route("/api/v1/vms/{name}/definition", get(definition))
        .route(
            "/api/v1/vms/{name}",
            axum::routing::put(put_definition).delete(delete_definition),
        )
        .route("/api/v1/vms/{name}/move", post(move_vm))
        .route("/api/v1/vms/{name}/{action}", post(action))
        .route("/api/v1/vms/{name}/console", get(console))
        .with_state(ctx)
}
