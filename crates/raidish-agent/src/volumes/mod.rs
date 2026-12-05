//! The volumes on this node: the ones it writes, exports and attaches, the
//! ones it exports proxied to a writer elsewhere, and handing them between
//! nodes (`handoff`). What it has of each is one table (`table`); the slow
//! work (a handoff from here, a clean stop) runs in the background
//! (`background`).

pub(crate) mod background;
pub(crate) mod handoff;
pub(crate) mod plan;
mod table;

pub(crate) use table::*;

/// What the deciding code may know of the volumes here: read only, so it
/// can't change what runs (and tests can give it their own). The VM side
/// reads it, and so do the volume side's plans (`plan`).
pub(crate) trait VolumeView {
    /// Whether this node has anything of `name` (writes, proxies, or is
    /// handing it to or from here).
    fn has(&self, name: &DatasetName) -> bool;
    /// Whether this node writes `name`.
    fn writes(&self, name: &DatasetName) -> bool;
    /// The lease owner `name` is written here under, if it is.
    fn owner_of(&self, name: &DatasetName) -> Option<String>;
    /// The volumes written here, and how each is exported.
    fn running(&self) -> Vec<(DatasetName, Transport)>;
    /// How `name` is exported, if it's written here.
    fn export_transport(&self, name: &DatasetName) -> Option<Transport>;
    /// How `name` is exported, if it's proxied here (written elsewhere).
    fn proxy_transport(&self, name: &DatasetName) -> Option<Transport>;
    /// The volumes proxied here.
    fn proxied(&self) -> Vec<DatasetName>;
}

impl VolumeView for Volumes {
    fn has(&self, name: &DatasetName) -> bool {
        Volumes::has(self, name)
    }
    fn writes(&self, name: &DatasetName) -> bool {
        Volumes::writes(self, name)
    }
    fn owner_of(&self, name: &DatasetName) -> Option<String> {
        self.owned(name, |o| o.lease.owner.clone())
    }
    fn running(&self) -> Vec<(DatasetName, Transport)> {
        Volumes::running(self)
    }
    fn export_transport(&self, name: &DatasetName) -> Option<Transport> {
        self.owned(name, |o| o.export.transport)
    }
    fn proxy_transport(&self, name: &DatasetName) -> Option<Transport> {
        Volumes::proxy_transport(self, name)
    }
    fn proxied(&self) -> Vec<DatasetName> {
        Volumes::proxied(self)
    }
}

use crate::attach::Attacher;
use crate::cluster::lease::HeldLease;
use crate::committer::PoolAdmin;
use crate::committer::dataset_resource;
use crate::events::{EventKind, Level, Subject};
use crate::inode::{DatasetProps, Transport};
use crate::placement::Placement;
use crate::types::DatasetName;
use crate::volume::VolumeInfo;
use crate::{Agent, Attach, StartError, hold, peer_host};
use background::Work;
use std::sync::Arc;
use std::time::Duration;

/// How long after a failed attach the agent tries again.
pub(crate) const ATTACH_RETRY: Duration = Duration::from_secs(10);

impl Agent {
    /// Stop what no longer belongs here (deleted, disabled, moved, changed
    /// transport) once no VM here uses it, handing it over where it can
    /// be; start what belongs here.
    pub(crate) async fn reconcile_volumes(&mut self, p: &Placement) {
        let actions = plan::plan_volumes(p, &*self.shared.volumes);
        self.act_on_volumes(p, actions).await;
    }

    /// Exports of volumes attached here and written elsewhere.
    pub(crate) async fn reconcile_proxies(&mut self, p: &Placement) {
        let actions = plan::plan_proxies(p, &*self.shared.volumes);
        self.act_on_volumes(p, actions).await;
    }

    /// Carry out what a plan decided. What a step finds when it runs (a
    /// handoff that can't be done, a volume busy being handed) is handled
    /// here; the rest was decided.
    /// A volume with work under way in the background is left alone until
    /// it's done.
    pub(crate) async fn act_on_volumes(&mut self, p: &Placement, actions: Vec<plan::VolumeAction>) {
        for a in actions {
            if self.bg.busy(a.name()) {
                continue;
            }
            // Stopping (see `drain`): nothing new starts here.
            if self.stopping.is_some()
                && matches!(
                    a,
                    plan::VolumeAction::Start { .. } | plan::VolumeAction::AddProxy { .. }
                )
            {
                continue;
            }
            match a {
                plan::VolumeAction::HandOff { name, to } => {
                    if self.peer.is_none() {
                        // No peer I/O: no handoff, a stop instead.
                        self.stop_volume(&name);
                    } else if let Err(e) = self.hand_off(&name, to) {
                        tracing::warn!("agent: handing '{}' to {}: {}", name, to, e);
                    }
                }
                plan::VolumeAction::Stop(name) => self.stop_volume(&name),
                plan::VolumeAction::Start {
                    name,
                    transport,
                    attach,
                } => {
                    let Some(v) = p.volume(&name) else {
                        continue;
                    };
                    if let Err(e) = self.start(v, transport, attach).await {
                        let e = match e {
                            StartError::Busy(e) => {
                                tracing::warn!("agent: starting volume '{}': {}", name, e);
                                continue;
                            }
                            StartError::Failed(e) => e,
                        };
                        self.note_once(
                            Level::Error,
                            EventKind::VolumeStartFailed,
                            Subject::volume(&name),
                            format!("Volume '{}' failed to start on {}: {}", name, self.node, e),
                        );
                    }
                }
                plan::VolumeAction::AddProxy {
                    name,
                    transport,
                    attach,
                } => {
                    let Some(v) = p.volume(&name) else {
                        continue;
                    };
                    if let Err(e) = self.add_proxy(v, transport, attach).await {
                        tracing::warn!("agent: proxying volume '{}': {}", name, e);
                    }
                }
                plan::VolumeAction::RemoveProxy(name) => self.remove_proxy(&name).await,
            }
        }
    }

    /// What the background work needs of the agent.
    pub(crate) fn ctx(&self) -> background::Ctx {
        background::Ctx {
            node: self.node,
            shared: self.shared.clone(),
            attacher: self.attacher.clone(),
            events: self.events.clone(),
        }
    }

    /// Stop volume `name` here, cleanly, in the background (it says so
    /// when it's done).
    fn stop_volume(&mut self, name: &DatasetName) {
        let Some(w) = self.sup.writer() else {
            return;
        };
        let (parts, lost) = (w.parts.clone(), w.lost.clone());
        let Some((v, marker)) = self.shared.volumes.begin_stop(name, parts.wgen) else {
            return;
        };
        tracing::info!("agent: stopping volume '{}' here", name);
        let wgen = parts.wgen;
        let f = background::stop_clean(self.ctx(), parts, lost, name.clone(), v, marker);
        self.bg.spawn(name, wgen, Work::Stop, f);
    }

    /// Hand volume `name`, written here, to node `to`, in the background
    /// (see `handoff`). Err: it couldn't start (still run here).
    fn hand_off(&mut self, name: &DatasetName, to: crate::types::NodeId) -> Result<(), String> {
        let p = self.peer.as_ref().ok_or("no peer I/O")?;
        let (connector, port) = (p.connector.clone(), p.port);
        let addr = self.peer_addr(to)?;
        let w = self.sup.writer().ok_or("no writer here")?;
        let h = handoff::HandOff {
            cx: self.ctx(),
            w: w.parts.clone(),
            writer_lost: w.lost.clone(),
            connector,
            addr,
            port,
            name: name.clone(),
            to,
        };
        let work = Work::HandOff { to };
        self.bg.spawn(name, w.wgen, work, h.run());
        Ok(())
    }

    /// Say how the background work that finished went. A handoff that
    /// didn't happen is planned again next tick, if the volume's still
    /// written here.
    pub(crate) async fn collect_background(&mut self) {
        for (name, work, r) in self.bg.collect().await {
            let Err(e) = r else {
                continue;
            };
            match work {
                Work::HandOff { to } => {
                    tracing::warn!("agent: handing '{}' to {}: {}", name, to, e)
                }
                Work::Stop => tracing::warn!("agent: stopping '{}': {}", name, e),
            }
        }
    }

    /// Run volume `v` here, exported over `transport`; `attach` the
    /// kernel device too (a VM's disks aren't: qemu is the NBD client).
    pub(crate) async fn start(
        &mut self,
        v: &VolumeInfo,
        transport: Transport,
        attach: bool,
    ) -> Result<(), StartError> {
        let parts = self
            .sup
            .ensure_writer()
            .await
            .map_err(StartError::Failed)?
            .parts
            .clone();
        // Exported here already, proxied to a writer that's gone: that
        // export is taken over (its clients keep their connections). Over
        // another transport it can't be (it would be served over one while
        // recorded as the other, and never removed): it goes first (I-27).
        if self
            .shared
            .volumes
            .proxy_transport(&v.name)
            .is_some_and(|t| t != transport)
        {
            self.remove_proxy(&v.name).await;
        }
        let mut guard = self
            .shared
            .volumes
            .begin_takeover(&v.name, parts.wgen, transport)
            .map_err(|e| StartError::Busy(e.to_string()))?;
        let lease =
            match HeldLease::acquire(self.leases.clone(), dataset_resource(&v.name), self.desc())
                .await
            {
                Ok(l) => Arc::new(l),
                Err(e) => {
                    guard.abort().await;
                    return Err(StartError::Busy(e));
                }
            };
        let lost = hold(&lease, None, self.wake());
        let started: Result<(Export, Option<Attach>), String> = async {
            let l = lease.clone();
            parts
                .fs
                .attach_dataset_leased(
                    &v.name,
                    lease.holding(),
                    Some(lost.watch()),
                    Some(Arc::new(move || l.fresh())),
                )
                .await
                .map_err(|e| e.to_string())?;
            match guard.prior.take() {
                Some(p) => {
                    // Its writer is gone (that's why this node starts it):
                    // requests stuck retrying it let go now and wait for
                    // the local backend, or the pause would wait them out.
                    // Whatever it acknowledged and nobody flushed went with
                    // it (only its intent log is replayed): say so at the
                    // next flush (audit A2).
                    p.peer.retire();
                    let mut paused = p.export.io().pause_owned().await;
                    // Asked once paused: a write acknowledged while the
                    // pause drained requests counts too.
                    if p.peer.unflushed() {
                        p.export.io().poison();
                    }
                    paused.set(Arc::new(crate::volume_io::LocalIo::new(
                        parts.fs.clone(),
                        &v.name,
                    )));
                    p.peer.retire();
                    drop(paused);
                    Ok((p.export, Some(p.attach)))
                }
                None => Ok((parts.add_export(&v.name, transport).await?, None)),
            }
        }
        .await;
        let (export, prior_attach) = match started {
            Ok(x) => x,
            Err(e) => {
                parts.fs.abandon_dataset(&v.name);
                lease.release().await;
                guard.abort().await;
                return Err(StartError::Failed(e));
            }
        };
        let needs_attach = prior_attach.is_none() && attach;
        let vol = Owned {
            lease,
            lost,
            handed_from: Default::default(),
            export,
            attach: prior_attach.unwrap_or_default(),
            attach_tried: std::time::Instant::now(),
        };
        // Written here from now on (peers may proxy to it); the device next.
        if let Err(vol) = guard.finish(vol, Took::Running) {
            // Its writer is gone: nothing can be committed (H-16).
            wind_down(&*self.attacher, Some(&parts), &v.name, vol, false).await;
            return Err(StartError::Busy("this node's writer went away".into()));
        }
        let attached = if needs_attach {
            let a = Attach::of(self.attacher.attach(&v.name, transport).await);
            self.shared.volumes.set_attach(&v.name, a.clone());
            a
        } else {
            self.shared
                .volumes
                .owned(&v.name, |o| o.attach.clone())
                .unwrap_or_default()
        };
        self.events.clear(&Subject::volume(&v.name));
        self.note(
            Level::Info,
            EventKind::VolumeStarted,
            Subject::volume(&v.name),
            format!(
                "Volume '{}' started on {} ({}{})",
                v.name,
                self.node,
                transport,
                attached.on()
            ),
        );
        if let Some(n) = attached.error() {
            self.note(
                Level::Warn,
                EventKind::VolumeNotAttached,
                Subject::volume(&v.name),
                format!(
                    "Volume '{}' is exported but not attached on {}: {}",
                    v.name, self.node, n
                ),
            );
        }
        // Moved here on request: done, clear the request.
        if v.props.move_to == Some(self.node) {
            let props = DatasetProps {
                move_to: None,
                ..v.props.clone()
            };
            if let Err(e) = self.committer.set_props(&v.name, &props).await {
                tracing::warn!("agent: clearing the move of '{}': {}", v.name, e);
            }
        }
        Ok(())
    }

    /// Attach again the kernel devices of running volumes whose attach
    /// failed (the helper or a kernel module was missing, a transient
    /// error), so whatever waits for the device (see `crate::csi`) gets it.
    pub(crate) async fn retry_attach(&mut self) {
        for (name, t) in self.shared.volumes.attach_due(ATTACH_RETRY) {
            let attach = Attach::of(self.attacher.attach(&name, t).await);
            if attach.error().is_none() {
                tracing::info!("agent: attached volume '{}'{}", name, attach.on());
            }
            self.shared.volumes.set_attach(&name, attach);
        }
    }

    /// Stop running `name`, whose lease is lost: detach, unexport, and
    /// drop it without writing.
    pub(crate) async fn stop_lost(&mut self, name: &DatasetName) {
        let Some(v) = self.shared.volumes.take_owned(name) else {
            return;
        };
        let w = self.sup.writer().map(|w| &w.parts);
        wind_down(&*self.attacher, w, name, v, false).await;
    }

    /// Where node `node`'s peer I/O is: the host of its disk URLs (the
    /// name its certificate is issued for).
    pub(crate) fn peer_addr(&self, node: crate::types::NodeId) -> Result<String, String> {
        peer_host(&self.cluster.members.peers, node)
            .ok_or_else(|| format!("{} isn't a known peer", node))
    }

    /// Where volume `name`'s writer is, looked up live each time it's asked.
    pub(crate) fn locator(&self, name: &DatasetName, port: u16) -> Arc<dyn crate::peer_io::Locate> {
        let cluster = self.cluster.clone();
        let resource = dataset_resource(name);
        let me = self.node;
        let peers = self.cluster.members.peers.clone();
        Arc::new(move || {
            let state = cluster.status().state;
            let now = crate::cluster::now_ms();
            let l = state.live_lease(&resource, now)?;
            let node = l.holder.node?;
            if node == me {
                return None; // written here: nothing to proxy to
            }
            Some((peer_host(&peers, node)?, port, l.epoch))
        })
    }

    /// Put what was handed to this node (see `handoff`) with what it runs.
    pub(crate) async fn adopt_handed_over(&mut self, p: &Placement) {
        for (name, transport, attach) in self.shared.volumes.pick_up() {
            if attach.device().is_none() && !p.vm.disks.contains(&name) {
                let a = Attach::of(self.attacher.attach(&name, transport).await);
                self.shared.volumes.set_attach(&name, a);
            }
            self.note(
                Level::Info,
                EventKind::VolumeHandedOver,
                Subject::volume(&name),
                format!("Volume '{}' was handed over to {}", name, self.node),
            );
            if let Some(v) = p.volume(&name)
                && v.props.move_to == Some(self.node)
            {
                let props = DatasetProps {
                    move_to: None,
                    ..v.props.clone()
                };
                if let Err(e) = self.committer.set_props(&name, &props).await {
                    tracing::warn!("agent: clearing the move of '{}': {}", name, e);
                }
            }
        }
    }

    /// Export volume `v` here over `t`, its I/O proxied to whichever node
    /// writes it; `attach` the kernel device too.
    pub(crate) async fn add_proxy(
        &mut self,
        v: &VolumeInfo,
        t: Transport,
        attach: bool,
    ) -> Result<(), String> {
        let Some(p) = &self.peer else {
            return Ok(());
        };
        let (connector, port) = (p.connector.clone(), p.port);
        let parts = self.sup.ensure_writer().await?.parts.clone();
        let locate = self.locator(&v.name, port);
        let peer = Arc::new(
            crate::peer_io::PeerIo::new(&v.name, connector, locate).retry_for(handoff::PROXY_RETRY),
        );
        let handle = parts
            .exporter(t)
            .add_export_io(&v.name, v.size_bytes, peer.clone())
            .map_err(|e| e.to_string())?;
        let proxy = Proxied {
            peer,
            export: Export::new(t, handle),
            attach: Attach::Exported,
        };
        let proxy = if attach {
            match self.attacher.attach(&v.name, t).await {
                Ok(d) => Proxied {
                    attach: Attach::device_of(d),
                    ..proxy
                },
                Err(e) => {
                    // Not exported without its device: the next tick tries
                    // the whole thing again.
                    proxy.take_down(&v.name).await;
                    return Err(format!("attaching: {}", e));
                }
            }
        } else {
            proxy
        };
        if let Err(proxy) = self.shared.volumes.add_proxied(&v.name, parts.wgen, proxy) {
            // Claimed meanwhile (a handoff to here), or its writer's gone.
            self.take_down_proxy(&v.name, proxy).await;
            return Err("taken meanwhile".into());
        }
        tracing::info!(
            "agent: exporting volume '{}' here ({}), proxied to its writer",
            v.name,
            t
        );
        Ok(())
    }

    /// Stop exporting the proxied volume `name` here.
    pub(crate) async fn remove_proxy(&mut self, name: &DatasetName) {
        let Some(proxy) = self.shared.volumes.take_proxied(name) else {
            return;
        };
        self.take_down_proxy(name, proxy).await;
        tracing::info!("agent: no longer exporting proxied volume '{}' here", name);
    }

    /// Stop serving `proxy` (out of `Volumes` already): its device, then
    /// its export (`Proxied::take_down`). Retired first: unexported while
    /// it still retried a writer that's gone, the export's drain and last
    /// sync waited `PROXY_RETRY` per request, the agent loop stuck behind
    /// them (structural triage, `remove_proxy`).
    pub(crate) async fn take_down_proxy(&self, name: &DatasetName, proxy: Proxied) {
        proxy.retire();
        if proxy.attach.device().is_some()
            && let Err(e) = self.attacher.detach(name, proxy.export.transport).await
        {
            tracing::warn!("agent: detaching proxied '{}': {}", name, e);
        }
        proxy.take_down(name).await;
    }
}

/// Stop volume `name` (`v`, out of the table already) on writer `w`:
/// detach its device, unexport it, and (`clean`) sync it and release the
/// lease; otherwise (its lease or the writer's lost) drop it without
/// writing. Inline: the background's is `background::stop_clean`.
pub(crate) async fn wind_down(
    attacher: &dyn Attacher,
    w: Option<&WriterParts>,
    name: &DatasetName,
    v: Owned,
    clean: bool,
) {
    // Lost, it's let go of first (H-16): what's still in flight, the
    // device's last writes included, then fails at once rather than being
    // drained and synced into a dataset this node may no longer write.
    // (Acknowledged writes are in its intent log, replayed by the next
    // owner.)
    if !clean && let Some(w) = w {
        w.fs.abandon_dataset(name);
    }
    if v.attach.device().is_some()
        && let Err(e) = attacher.detach(name, v.export.transport).await
    {
        tracing::warn!("agent: detaching '{}': {}", name, e);
    }
    if !clean {
        v.export.abort().await;
        return;
    }
    let removed = v.export.close().await;
    if let Some(w) = w {
        if let Err(e) = removed {
            tracing::warn!("agent: unexporting '{}': {}", name, e);
        }
        if let Err(e) = w.fs.detach_dataset(name).await {
            // Its intent log is replayed once the lease is released.
            tracing::warn!("agent: last sync of '{}': {}", name, e);
            w.fs.abandon_dataset(name);
        }
    }
    v.lease.release().await;
}
