//! Maintenance (MAINT-2) and a graceful stop (MAINT-1).
//!
//! A node in maintenance (`ClusterState::cordoned`) gets nothing new
//! placed on it (`Placement::avoid`). A draining one also has what it
//! writes moved off: each tick its agent asks each volume (a VM's anchor,
//! for a VM's disks) to move (`move_to`) to where it would be placed were
//! this node gone ([`plan_drain`]); the handoffs and live migrations that
//! follow are the ordinary ones. Its service datasets are stopped where
//! another node may take them (`services`).
//!
//! Asked to stop (SIGTERM), the agent puts its own node in maintenance
//! (`Cordon::Shutdown`, lifted when it starts again), drains it for up to
//! `drain_timeout_secs`, then stops what's left cleanly: the services, the
//! VMs (shut down, then forced off), the volumes (synced and let go of,
//! so the next node needs no replay), the proxies, and last its writer's
//! and node's leases. Only then does the committer stop and the API go
//! (`raidish_http::server`).

use crate::cluster::LeaseOp;
use crate::cluster::state::{Cordon, Response};
use crate::committer::PoolAdmin;
use crate::events::{EventKind, Level, Subject};
use crate::inode::DatasetProps;
use crate::placement::{Drain, Placement, plan_drain};
use crate::types::DatasetName;
use crate::{Agent, services, volumes};
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

/// How long a stop waits for the node to drain, by default.
pub const DRAIN_TIMEOUT: Duration = Duration::from_secs(60);
/// How long a VM left at the end is given to shut down before it's forced
/// off.
const VM_SHUTDOWN: Duration = Duration::from_secs(15);
/// How long the services and the background work are given at the end.
const WIND_DOWN: Duration = Duration::from_secs(20);

impl Agent {
    /// Whether this node is to be drained: in maintenance that drains, or
    /// stopping.
    pub(crate) fn draining(&self, p: &Placement) -> bool {
        self.stopping.is_some() || p.state.cordon(self.node).is_some_and(Cordon::drains)
    }

    /// One tick of draining: ask what's written here to move off (see the
    /// module docs). What's left, for [`Agent::drained`].
    pub(crate) async fn drain_step(&mut self, p: &Placement) -> Drain {
        let anchor_of: BTreeMap<DatasetName, DatasetName> = match self.vm {
            Some(_) => self
                .vms
                .specs
                .values()
                .filter(|s| s.usable())
                .filter_map(|s| Some((s.anchor()?.clone(), s.volumes())))
                .flat_map(|(a, vols)| vols.iter().map(move |v| (v.clone(), a.clone())))
                .collect(),
            None => BTreeMap::new(),
        };
        let d = plan_drain(p, self.volumes_here(), &anchor_of);
        for (name, to) in &d.moves {
            let Some(v) = p.volume(name) else {
                continue;
            };
            let props = DatasetProps {
                move_to: Some(*to),
                ..v.props.clone()
            };
            // Only if the settings are still what this tick read: a change
            // made meanwhile (a CSI publish, an admin's) isn't overwritten;
            // the next tick reads it and decides again.
            match self.committer.set_props_if(name, &v.props, &props).await {
                Ok(()) => self.note(
                    Level::Info,
                    EventKind::VolumeDrained,
                    Subject::volume(name),
                    format!(
                        "Volume '{}' moves off {} to {}: draining",
                        name, self.node, to
                    ),
                ),
                Err(e) => tracing::warn!("agent: draining '{}' to {}: {}", name, to, e),
            }
        }
        for name in &d.stuck {
            self.note_once(
                Level::Warn,
                EventKind::VolumeDrained,
                Subject::volume(name),
                format!(
                    "Volume '{}' can't move off draining {}: no other node may run it",
                    name, self.node
                ),
            );
        }
        if !d.moves.is_empty() {
            self.wake().notify_one();
        }
        d
    }

    /// Whether the drain is over: nothing left that could move, nothing
    /// under way (handoffs, migrations, VMs stopping for a cold move).
    pub(crate) fn drained(&self) -> bool {
        self.drain.as_ref().is_some_and(Drain::done) && self.bg.idle() && self.vms.states.is_empty()
    }

    /// Asked to stop: put this node in maintenance (unless it already
    /// drains), drain it until `deadline`.
    pub(crate) async fn begin_stop(&mut self, deadline: Instant) {
        tracing::info!(
            "agent: stopping: draining {} for up to {}s",
            self.node,
            deadline.saturating_duration_since(Instant::now()).as_secs()
        );
        self.stopping = Some(deadline);
        if let Some((phase, _)) = &self.svc {
            let _ = phase.send(services::Phase::Drain);
        }
        let drains = self
            .cluster
            .status()
            .state
            .cordon(self.node)
            .is_some_and(Cordon::drains);
        if !drains {
            self.set_cordon(Some(Cordon::Shutdown)).await;
        }
    }

    /// Put this node in maintenance, or take it out (None).
    pub(crate) async fn set_cordon(&self, cordon: Option<Cordon>) {
        let op = LeaseOp::Cordon {
            node: self.node,
            cordon,
        };
        match tokio::time::timeout(Duration::from_secs(5), self.leases.call(&op)).await {
            Ok(Ok(Response::Refused(e))) => {
                tracing::warn!("agent: maintenance of {}: {}", self.node, e)
            }
            Ok(Err(e)) => tracing::warn!("agent: maintenance of {}: {}", self.node, e),
            Err(_) => tracing::warn!("agent: maintenance of {}: timed out", self.node),
            Ok(Ok(_)) => {}
        }
    }

    /// Started again: a maintenance this node put itself in to stop is over
    /// (one an admin asked for stays).
    pub(crate) async fn lift_own_cordon(&mut self) {
        if self.cordon_checked {
            return;
        }
        match self.cluster.status().state.cordon(self.node) {
            Some(Cordon::Shutdown) => {
                self.set_cordon(None).await;
                if self.cluster.status().state.cordon(self.node) != Some(Cordon::Shutdown) {
                    self.cordon_checked = true;
                }
            }
            _ => self.cordon_checked = true,
        }
    }

    /// The end of a stop: what didn't move off goes down cleanly, then the
    /// writer's and the node's leases are given back.
    pub(crate) async fn final_stop(&mut self) {
        let left = self
            .drain
            .as_ref()
            .map_or(0, |d| d.moving.len() + d.stuck.len());
        tracing::info!(
            "agent: stopping what's left on {} ({})",
            self.node,
            if self.drained() {
                "drained".to_string()
            } else {
                format!("not drained, {} volume(s) left", left)
            }
        );
        // The services, cleanly, in their own task.
        if let Some((phase, task)) = self.svc.take() {
            let _ = phase.send(services::Phase::Stop);
            if tokio::time::timeout(WIND_DOWN, task).await.is_err() {
                tracing::info!("agent: the services didn't stop in time");
            }
        }
        // The VMs left: shut down, then forced off.
        if let Some(vm) = self.vm.clone() {
            for v in self.domains().await.ours {
                let name = v.name.as_str();
                if let Err(e) = vm.virsh.shutdown(name).await {
                    tracing::warn!("agent: shutting down VM '{}': {}", name, e);
                }
            }
            let until = Instant::now() + VM_SHUTDOWN;
            while Instant::now() < until && !self.domains().await.ours.is_empty() {
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            for v in self.domains().await.ours {
                tracing::info!("agent: VM '{}' didn't shut down: forcing it off", v.name);
                if let Err(e) = vm.virsh.destroy(v.name.as_str()).await {
                    tracing::warn!("agent: forcing off VM '{}': {}", v.name, e);
                }
            }
        }
        // Volume work under way finishes first (a handoff half done is
        // undone by its own task).
        let until = Instant::now() + WIND_DOWN;
        while !self.bg.idle() && Instant::now() < until {
            self.collect_background().await;
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        self.collect_background().await;
        if let Some(w) = self.sup.writer() {
            let wgen = w.wgen;
            let parts = w.parts.clone();
            let dropped = self.shared.volumes.drop_writer(wgen);
            let attacher = &*self.attacher;
            futures::future::join_all(dropped.owned.into_iter().map(|(n, v)| {
                let parts = &parts;
                async move { volumes::wind_down(attacher, Some(parts), &n, v, true).await }
            }))
            .await;
            let me = &*self;
            futures::future::join_all(
                dropped
                    .proxies
                    .into_iter()
                    .map(|(n, p)| async move { me.take_down_proxy(&n, p).await }),
            )
            .await;
        }
        self.sup.release().await;
        tracing::info!("agent: stopped");
    }
}
