//! Can it move there (MIG-4), moving it, and start/stop actions.

use super::*;

/// The nodes whose `node/` lease is live.
pub(super) fn live_nodes(cluster: &Cluster) -> std::collections::BTreeSet<NodeId> {
    let now = crate::cluster::now_ms();
    cluster
        .status()
        .state
        .live_nodes(now)
        .map(|(n, _)| n)
        .collect()
}

pub(super) async fn nodes_facts(
    _auth: crate::auth::CanRead,
    State(st): State<Arc<VmsState>>,
    State(volumes): State<Arc<VolumesState>>,
    State(cluster): State<Arc<Cluster>>,
) -> Result<Json<FactsView>, ApiError> {
    let mut nodes = volumes.admin.node_facts().await?;
    // This node's own, as fresh as it has them.
    if let Some(f) = st.facts.latest() {
        nodes.insert(f.node, f);
    }
    Ok(Json(FactsView {
        nodes: nodes.0,
        live: live_nodes(&cluster).into_iter().collect(),
    }))
}

/// POST /api/v1/vm/check (nodes only): what this node says now about
/// running a VM with that CPU (see `crate::vm_check::Live`).
pub(super) async fn check_here(
    _node: crate::auth::IsNode,
    State(st): State<Arc<VmsState>>,
    ask: Json<crate::vm_check::LiveAsk>,
) -> Json<crate::vm_check::Live> {
    let cpu = match (&st.runtime, &ask.cpu) {
        (Some(rt), Some(cpu)) => Some(rt.virsh.cpu_compare(cpu).await.map_err(String::from)),
        _ => None,
    };
    Json(crate::vm_check::Live {
        cpu,
        available: Some(crate::node_facts::available_memory()),
    })
}

/// What the node running a VM says about moving it (`POST
/// /api/v1/vm/probe/<node>?vm=`).
#[derive(Serialize, Deserialize, Clone, Debug, Default)]
pub struct SourceNow {
    /// Its facts, its libvirt TLS to `node` probed now.
    pub facts: Option<crate::node_facts::NodeFacts>,
    /// The VM's domain as it runs (its CPU as the guest has it, see
    /// `vm_check::judged_domain`).
    pub domain: Option<String>,
}

/// `?vm=` on a probe.
#[derive(Deserialize, Default)]
pub(super) struct VmAt {
    pub(super) vm: Option<String>,
}

/// POST /api/v1/vm/probe/<node>[?vm=] (nodes only): see `SourceNow`.
pub(super) async fn probe_now(
    _n: crate::auth::IsNode,
    Path(node): Path<String>,
    Query(VmAt { vm }): Query<VmAt>,
    State(st): State<Arc<VmsState>>,
) -> Result<Json<SourceNow>, ApiError> {
    let node = node_param(&node)?;
    Ok(Json(source_now(&st, node, vm.as_deref()).await))
}

/// A node named in a request (`node-<id>`).
pub(super) fn node_param(n: &str) -> Result<NodeId, ApiError> {
    n.parse()
        .map_err(|e: crate::types::NameError| ApiError::bad(e.to_string()))
}

pub(super) async fn source_now(st: &VmsState, to: NodeId, vm: Option<&str>) -> SourceNow {
    let domain = match (&st.runtime, vm) {
        (Some(rt), Some(vm)) => rt.virsh.dumpxml_judged(vm).await.ok(),
        _ => None,
    };
    SourceNow {
        facts: st.facts.with_fresh_probe(to).await,
        domain,
    }
}

/// The source's say (see `SourceNow`) about moving `vm` to `to`.
pub(super) async fn fresh_source(
    st: &VmsState,
    cluster: &Cluster,
    source: NodeId,
    to: NodeId,
    vm: &str,
) -> SourceNow {
    match peer_url(cluster, source) {
        Ok(None) => source_now(st, to, Some(vm)).await,
        Ok(Some(url)) => async {
            st.http
                .post(format!("{}/api/v1/vm/probe/{}?vm={}", url, to, vm))
                .timeout(Duration::from_secs(30))
                .send()
                .await
                .ok()?
                .json::<SourceNow>()
                .await
                .ok()
        }
        .await
        .unwrap_or_default(),
        Err(_) => SourceNow::default(),
    }
}

pub(super) async fn check_vm(
    st: &VmsState,
    cluster: &Cluster,
    volumes: &VolumesState,
    name: &VmName,
    only: Option<NodeId>,
) -> Result<CheckView, ApiError> {
    use crate::vm_check::{Mode, check, cpu_to_compare, needs};
    let spec = spec(volumes, name).await?;
    if let Some(e) = spec.error() {
        return Err(ApiError::bad(e.to_string()));
    }
    let needs = needs(&spec.xml)?;
    let facts = volumes.admin.node_facts().await?;
    let live = &live_nodes(cluster);
    let holder = vm_node(cluster, &spec);
    let running_on = holder.filter(|_| cluster.status().state.vms.contains_key(name));
    let source = running_on.and_then(|n| facts.get(&n)).cloned();
    let mut names: std::collections::BTreeSet<NodeId> = facts.keys().copied().collect();
    names.insert(cluster.members.me);
    names.extend(cluster.members.peers.keys().copied());
    // Each node judged at once (H-32): a source probe and a live ask per
    // node, none waiting on another's.
    let (running_on, source, needs, facts) = (&running_on, &source, &needs, &facts);
    let verdicts: Vec<_> = futures::future::join_all(
        names
            .into_iter()
            .filter(|node| !only.is_some_and(|o| o != *node) && *running_on != Some(*node))
            .map(|node| async move {
                let target = facts.get(&node).cloned();
                let up = live.contains(&node);
                // The source's say, now: reaching this node's libvirt, and
                // the VM as it runs (judged by that, as the migration will
                // be).
                let now = match (running_on, up) {
                    (Some(s), true) => fresh_source(st, cluster, *s, node, name).await,
                    _ => SourceNow::default(),
                };
                let src = now.facts.or_else(|| source.clone());
                let needs = now
                    .domain
                    .as_deref()
                    .and_then(|x| crate::vm_check::needs(x).ok())
                    .unwrap_or_else(|| needs.clone());
                let cpu = cpu_to_compare(&needs, src.as_ref());
                let live_ans = if !up {
                    None
                } else {
                    match peer_url(cluster, node) {
                        Ok(None) => Some(crate::vm_check::Live {
                            cpu: match (&st.runtime, &cpu) {
                                (Some(rt), Some(c)) => {
                                    Some(rt.virsh.cpu_compare(c).await.map_err(String::from))
                                }
                                _ => None,
                            },
                            available: Some(crate::node_facts::available_memory()),
                        }),
                        Ok(Some(url)) => {
                            crate::agent::migrate_ask_live(&st.http, &url, cpu.clone()).await
                        }
                        Err(_) => None,
                    }
                };
                let mut v = check(
                    &needs,
                    node,
                    src.as_ref(),
                    target.as_ref(),
                    live_ans.as_ref(),
                );
                if !up {
                    v.mode = Mode::No;
                    v.reasons.insert(
                        0,
                        crate::vm_check::Reason {
                            level: crate::vm_check::ReasonLevel::No,
                            text: format!("{} is down", node),
                        },
                    );
                }
                v
            }),
    )
    .await;
    let running_on = *running_on;
    if let Some(o) = only {
        if verdicts.is_empty() && running_on != Some(o) {
            return Err(ApiError::new(Status::NOT_FOUND, format!("no node '{}'", o)));
        }
    }
    Ok(CheckView {
        vm: name.clone(),
        running_on,
        verdicts,
    })
}

/// `?nodes=a,b`.
#[derive(Deserialize, Default)]
pub(super) struct NodesAt {
    pub(super) nodes: Option<String>,
}

/// GET /api/v1/vm/cpu-baseline[?nodes=a,b]: the CPU every one of those
/// nodes (default: all that run VMs) can give a guest, migratable, as a
/// `<cpu>` for a domain's XML. Worked out by this node's libvirt from the
/// nodes' stored domcapabilities.
pub(super) async fn cpu_baseline(
    _auth: crate::auth::CanRead,
    Query(NodesAt { nodes }): Query<NodesAt>,
    State(st): State<Arc<VmsState>>,
    State(volumes): State<Arc<VolumesState>>,
) -> Result<String, ApiError> {
    let nodes = nodes.as_deref();
    let rt = st.runtime.as_ref().ok_or_else(|| {
        // Another node may: the CLI tries the next on a 5xx.
        ApiError::new(
            Status::SERVICE_UNAVAILABLE,
            "this node runs no VMs (no libvirt to work it out): ask one that does".to_string(),
        )
    })?;
    let facts = volumes.admin.node_facts().await?;
    let want: Option<Vec<&str>> = nodes.map(|n| n.split(',').map(str::trim).collect());
    let mut caps = Vec::new();
    let mut used = Vec::new();
    for (n, f) in facts.iter() {
        if want
            .as_ref()
            .is_some_and(|w| !w.contains(&n.name().as_str()))
        {
            continue;
        }
        if let Some(l) = f.libvirt.as_ref().filter(|l| !l.domcapabilities.is_empty()) {
            caps.push(l.domcapabilities.clone());
            used.push(n.name());
        }
    }
    if let Some(w) = &want {
        if let Some(missing) = w.iter().find(|n| !used.iter().any(|u| u == *n)) {
            return Err(ApiError::bad(format!(
                "no libvirt facts from '{}'",
                missing
            )));
        }
    }
    if caps.is_empty() {
        return Err(ApiError::bad(
            "no node has reported its libvirt yet".to_string(),
        ));
    }
    let cpu = rt.virsh.cpu_baseline(&caps).await?;
    Ok(format!(
        "<!-- every one of {} can run this -->\n{}",
        used.join(", "),
        cpu.trim_end()
    ))
}

/// `?node=`.
#[derive(Deserialize, Default)]
pub(super) struct NodeAt {
    pub(super) node: Option<String>,
}

pub(super) async fn check_route(
    _auth: crate::auth::CanRead,
    Path(name): Path<String>,
    Query(NodeAt { node }): Query<NodeAt>,
    State(st): State<Arc<VmsState>>,
    State(cluster): State<Arc<Cluster>>,
    State(volumes): State<Arc<VolumesState>>,
) -> Result<Json<CheckView>, ApiError> {
    let name = &vm(&name)?;
    let node = node.as_deref().map(node_param).transpose()?;
    check_vm(&st, &cluster, &volumes, name, node)
        .await
        .map(Json)
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn move_vm(
    auth: crate::auth::CanWrite,
    Path(name): Path<String>,
    State(events): State<crate::events::EventSink>,
    State(st): State<Arc<VmsState>>,
    State(cluster): State<Arc<Cluster>>,
    State(volumes): State<Arc<VolumesState>>,
    to: Json<MoveTo>,
) -> Result<Json<CheckView>, ApiError> {
    let (st, cluster, volumes) = (&*st, &*cluster, &*volumes);
    let name = &vm(&name)?;
    let spec = spec(volumes, name).await?;
    let Some(anchor) = spec.anchor() else {
        return Err(ApiError::bad(spec.error().unwrap_or_default().to_string()));
    };
    // Where it'd go, and how: refused if it can't run there (or, asked
    // for live, if it can't move live).
    let view = check_vm(st, cluster, volumes, name, Some(to.node)).await?;
    if let Some(v) = view.verdicts.first() {
        use crate::vm_check::Mode;
        if v.mode == Mode::No {
            return Err(ApiError::new(
                Status::CONFLICT,
                format!("VM '{}' can't run on {}: {}", name, to.node, v.why()),
            ));
        }
        if to.live && view.running_on.is_some() && v.mode != Mode::Live {
            return Err(ApiError::new(
                Status::CONFLICT,
                format!("VM '{}' can't move to {} live: {}", name, to.node, v.why()),
            ));
        }
    }
    let vols = volumes
        .admin
        .volumes()
        .await
        .map_err(|e| ApiError::new(Status::SERVICE_UNAVAILABLE, e.to_string()))?;
    let mut props = vols
        .into_iter()
        .find(|v| &v.name == anchor)
        .ok_or_else(|| ApiError::new(Status::NOT_FOUND, format!("no volume '{}'", anchor)))?
        .props;
    if !props.nodes.is_empty() && !props.nodes.contains(&to.node) {
        props.nodes.insert(0, to.node);
    }
    props.move_to = Some(to.node);
    volumes
        .admin
        .on_behalf(&auth.0)
        .set_props(anchor, &props)
        .await
        .map_err(|e| ApiError::new(Status::SERVICE_UNAVAILABLE, e.to_string()))?;
    events.emit(
        crate::events::Level::Info,
        EventKind::VmMove,
        Subject::vm(name),
        format!("VM '{}' asked to move to {}", name, to.node),
        Some(auth.0.name.clone()),
    );
    poke(st, cluster, &spec).await;
    Ok(Json(view))
}

pub(super) async fn action(
    auth: crate::auth::CanWrite,
    Path((name, action)): Path<(String, String)>,
    State(events): State<crate::events::EventSink>,
    State(st): State<Arc<VmsState>>,
    State(volumes): State<Arc<VolumesState>>,
    State(cluster): State<Arc<Cluster>>,
) -> Result<Json<()>, ApiError> {
    let (st, cluster, action) = (&*st, &*cluster, action.as_str());
    let name = &vm(&name)?;
    let spec = spec(&volumes, name).await?;
    match action {
        "start" => {
            if let Some(e) = spec.error() {
                return Err(ApiError::bad(e.to_string()));
            }
            set_intent(cluster, name, true).await?;
            poke(st, cluster, &spec).await;
        }
        "stop" => {
            set_intent(cluster, name, false).await?;
            poke(st, cluster, &spec).await;
        }
        "kill" => {
            set_intent(cluster, name, false).await?;
            let node = vm_node(cluster, &spec).ok_or_else(|| {
                ApiError::new(Status::CONFLICT, format!("'{}' isn't running", name))
            })?;
            on_node(st, cluster, node, name, "kill").await?;
        }
        "reboot" | "reset" | "restart" => {
            let node = vm_node(cluster, &spec).ok_or_else(|| {
                ApiError::new(Status::CONFLICT, format!("'{}' isn't running", name))
            })?;
            on_node(st, cluster, node, name, action).await?;
        }
        a => return Err(ApiError::bad(format!("unknown action '{}'", a))),
    }
    let (kind, what) = match action {
        "start" => (EventKind::VmStart, "asked to start"),
        "stop" => (EventKind::VmStop, "asked to shut down"),
        "kill" => (EventKind::VmKill, "forced off"),
        "reboot" | "restart" => (EventKind::VmReboot, "rebooted"),
        _ => (EventKind::VmReset, "reset"),
    };
    events.emit(
        crate::events::Level::Info,
        kind,
        Subject::vm(name),
        format!("VM '{}' {}", name, what),
        Some(auth.0.name.clone()),
    );
    Ok(Json(()))
}
