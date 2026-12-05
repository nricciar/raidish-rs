//! A VM's definition: read, put, delete, and its running intent.

use super::*;

/// GET /api/v1/vms/<name>/definition: its XML and change number.
pub(super) async fn definition(
    _auth: crate::auth::CanRead,
    Path(name): Path<String>,
    State(volumes): State<Arc<VolumesState>>,
) -> Result<Json<VmDef>, ApiError> {
    let name = &vm(&name)?;
    volumes
        .admin
        .vms()
        .await?
        .remove(name)
        .map(Json)
        .ok_or_else(|| ApiError::new(Status::NOT_FOUND, format!("no VM '{}'", name)))
}

/// PUT /api/v1/vms/<name>[?create=true][&change=N], the domain XML as the
/// body: store it, once it checks out (see `crate::vm_store`). `create`:
/// refuse if there is one; `change`: refuse unless the one there is that
/// change.
/// `?create=&change=` on a PUT.
#[derive(Deserialize, Default)]
pub(super) struct PutAt {
    #[serde(default)]
    pub(super) create: bool,
    pub(super) change: Option<u64>,
}

pub(super) async fn put_definition(
    auth: crate::auth::CanWrite,
    Path(name): Path<String>,
    Query(PutAt { create, change }): Query<PutAt>,
    State(volumes): State<Arc<VolumesState>>,
    body: axum::body::Body,
) -> Result<Json<VmDef>, ApiError> {
    let name = &vm(&name)?;
    let bytes = raidish_auth::http::read_body(body, crate::vm_store::MAX_XML)
        .await
        .map_err(|(s, m)| {
            if s == Status::PAYLOAD_TOO_LARGE {
                ApiError::new(
                    s,
                    format!(
                        "a VM definition is at most {} bytes",
                        crate::vm_store::MAX_XML
                    ),
                )
            } else {
                ApiError::new(s, m)
            }
        })?;
    let xml = String::from_utf8(bytes.to_vec()).map_err(|e| ApiError::bad(e.to_string()))?;
    let req = PutVm {
        name: name.clone(),
        xml,
        create,
        change,
    };
    volumes
        .admin
        .on_behalf(&auth.0)
        .put_vm(&req)
        .await
        .map(Json)
        .map_err(ApiError::from)
}

/// DELETE /api/v1/vms/<name>[?change=N]: delete its definition (its
/// volumes stay). A running VM is stopped by its node, as for any VM that
/// has no definition.
/// `?change=` on a DELETE.
#[derive(Deserialize, Default)]
pub(super) struct ChangeAt {
    pub(super) change: Option<u64>,
}

pub(super) async fn delete_definition(
    auth: crate::auth::CanWrite,
    Path(name): Path<String>,
    Query(ChangeAt { change }): Query<ChangeAt>,
    State(st): State<Arc<VmsState>>,
    State(cluster): State<Arc<Cluster>>,
    State(volumes): State<Arc<VolumesState>>,
) -> Result<Json<()>, ApiError> {
    let name = &vm(&name)?;
    let spec = spec(&volumes, name).await.ok();
    volumes
        .admin
        .on_behalf(&auth.0)
        .delete_vm(name, change)
        .await?;
    // Nothing should run it any more.
    set_intent(&cluster, name, false).await?;
    if let Some(spec) = spec {
        poke(&st, &cluster, &spec).await;
    }
    Ok(Json(()))
}

pub(super) async fn set_intent(
    cluster: &Cluster,
    name: &VmName,
    running: bool,
) -> Result<(), ApiError> {
    let op = LeaseOp::SetVm {
        name: name.clone(),
        running,
    };
    cluster
        .lease(&op, false)
        .await
        .map(|_| ())
        .map_err(ApiError::from)
}

/// Tell the VM's node to look now (best effort: it looks every tick anyway).
pub(super) async fn poke(st: &VmsState, cluster: &Cluster, spec: &VmSpec) {
    if let Some(node) = vm_node(cluster, spec) {
        let _ = on_node(st, cluster, node, "-", "poke").await;
    }
}
