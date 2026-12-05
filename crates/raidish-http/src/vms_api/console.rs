//! The VM console, bridged over a websocket (to here, or another node).

use super::*;

pub(super) async fn console(
    _auth: crate::auth::CanWrite,
    Path(name): Path<String>,
    raidish_auth::auth::Stream(peer): raidish_auth::auth::Stream,
    ws: WebSocketUpgrade,
    State(st): State<Arc<VmsState>>,
    State(volumes): State<Arc<VolumesState>>,
    State(cluster): State<Arc<Cluster>>,
) -> Result<Response, ApiError> {
    let name = &vm(&name)?;
    let spec = spec(&volumes, name).await?;
    let node = vm_node(&cluster, &spec)
        .ok_or_else(|| ApiError::new(Status::CONFLICT, format!("'{}' isn't running", name)))?;
    match peer_url(&cluster, node)? {
        None => {
            let rt = st.runtime.as_ref().ok_or_else(|| {
                ApiError::new(Status::NOT_FOUND, "this node runs no VMs".to_string())
            })?;
            // Only a domain this node started (as `local_do`).
            let ours = match (rt.ident(), rt.virsh.meta(name).await) {
                (Some(me), Ok(Some(m))) => me.owns(&m),
                (_, Err(e)) => {
                    return Err(ApiError::new(Status::SERVICE_UNAVAILABLE, e.to_string()));
                }
                _ => false,
            };
            if !ours {
                return Err(ApiError::new(
                    Status::CONFLICT,
                    format!("'{}' isn't running here", name),
                ));
            }
            let port = rt.virsh.vnc_port(name).await.ok_or_else(|| {
                ApiError::new(Status::CONFLICT, format!("'{}' has no console", name))
            })?;
            let host = rt.console.clone();
            Ok(ws.on_upgrade(move |s| until_closed(peer, bridge_tcp(s, host, port))))
        }
        Some(base) => {
            let url = format!(
                "{}/api/v1/vms/{}/console",
                base.replacen("https://", "wss://", 1)
                    .replacen("http://", "ws://", 1),
                name
            );
            Ok(ws.on_upgrade(move |s| until_closed(peer, bridge_ws(s, url))))
        }
    }
}

/// Run a console bridge until it ends, or until its caller's certificate
/// or token is revoked or expires (`raidish_auth::http::Connections`).
pub(super) async fn until_closed(
    peer: Option<raidish_auth::http::Lifeline>,
    bridge: impl std::future::Future<Output = std::io::Result<()>>,
) {
    let closed = async {
        match &peer {
            Some(p) => p.closed().await,
            None => std::future::pending().await,
        }
    };
    tokio::select! {
        r = bridge => if let Err(e) = r {
            tracing::warn!("console: {}", e);
        },
        _ = closed => {}
    }
}

pub(super) fn ws_err(e: axum::Error) -> std::io::Error {
    std::io::Error::other(e)
}

/// Browser ⇄ the VNC server on `host`:`port`.
pub(super) async fn bridge_tcp(stream: WebSocket, host: String, port: u16) -> std::io::Result<()> {
    let tcp = tokio::net::TcpStream::connect((host.as_str(), port)).await?;
    tcp.set_nodelay(true)?;
    let (mut rd, mut wr) = tcp.into_split();
    let (mut sink, mut source) = stream.split();
    let up = async {
        while let Some(m) = source.next().await {
            match m.map_err(ws_err)? {
                Message::Binary(b) => wr.write_all(&b).await?,
                Message::Close(_) => break,
                _ => {}
            }
        }
        Ok::<_, std::io::Error>(())
    };
    let down = async {
        let mut buf = vec![0u8; 64 * 1024];
        loop {
            let n = rd.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            sink.send(Message::Binary(buf[..n].to_vec().into()))
                .await
                .map_err(ws_err)?;
        }
        let _ = sink.send(Message::Close(None)).await;
        Ok::<_, std::io::Error>(())
    };
    tokio::select! {
        r = up => r,
        r = down => r,
    }
}

/// Browser ⇄ the console on the node that runs the VM (as this node).
pub(super) async fn bridge_ws(stream: WebSocket, url: String) -> std::io::Result<()> {
    use tokio_tungstenite::tungstenite::Message as M;
    let (peer, _) = tokio_tungstenite::connect_async_tls_with_config(
        url.as_str(),
        None,
        false,
        crate::tls::ws_connector(),
    )
    .await
    .map_err(|e| std::io::Error::other(format!("{}: {}", url, e)))?;
    let (mut psink, mut psource) = peer.split();
    let (mut sink, mut source) = stream.split();
    let up = async {
        while let Some(m) = source.next().await {
            match m.map_err(ws_err)? {
                Message::Binary(b) => {
                    psink
                        .send(M::Binary(b))
                        .await
                        .map_err(std::io::Error::other)?;
                }
                Message::Close(_) => break,
                _ => {}
            }
        }
        let _ = psink.send(M::Close(None)).await;
        Ok::<_, std::io::Error>(())
    };
    let down = async {
        while let Some(m) = psource.next().await {
            match m.map_err(std::io::Error::other)? {
                M::Binary(b) => sink.send(Message::Binary(b)).await.map_err(ws_err)?,
                M::Close(_) => break,
                _ => {}
            }
        }
        let _ = sink.send(Message::Close(None)).await;
        Ok::<_, std::io::Error>(())
    };
    tokio::select! {
        r = up => r,
        r = down => r,
    }
}

/// Is this node ready for VM `name` to migrate here (see the module doc)?
pub(super) async fn incoming(
    _node: crate::auth::IsNode,
    Path(name): Path<String>,
    State(st): State<Arc<VmsState>>,
    State(volumes): State<Arc<VolumesState>>,
    State(agent): State<crate::agent::AgentState>,
) -> Result<Json<crate::vm::Incoming>, ApiError> {
    let name = &vm(&name)?;
    let not_yet = |m: String| ApiError::new(Status::CONFLICT, m);
    let never = |m: &str| ApiError::new(Status::UNPROCESSABLE_ENTITY, m.to_string());
    let rt = st
        .runtime
        .as_ref()
        .ok_or_else(|| never("this node runs no VMs"))?;
    if rt.ident().is_none() {
        return Err(not_yet("the pool isn't open here yet".into()));
    }
    let spec = spec(&volumes, name).await?;
    if let Some(e) = spec.error() {
        return Err(ApiError::bad(e.to_string()));
    }
    let proxied: Vec<crate::types::DatasetName> = agent
        .read()
        .volumes
        .iter()
        .filter(|v| v.proxied && v.transport == crate::inode::Transport::Nbd)
        .map(|v| v.name.clone())
        .collect();
    let missing: Vec<&crate::types::DatasetName> = spec
        .volumes()
        .iter()
        .filter(|v| !proxied.contains(v))
        .collect();
    if !missing.is_empty() {
        return Err(not_yet(format!(
            "not exported here yet: {}",
            missing
                .iter()
                .map(|v| v.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        )));
    }
    Ok(Json(crate::vm::Incoming {
        uri: rt.migrate_uri.clone(),
        migrate_host: rt.migrate_host.clone(),
        nbd_host: rt.nbd.0.clone(),
        nbd_port: rt.nbd.1,
        console: rt.console.clone(),
        node: rt.node.clone(),
    }))
}
