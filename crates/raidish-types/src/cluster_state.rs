//! The replicated state: leases on named resources, each grant stamped with
//! a cluster-wide, monotonically increasing *epoch*.
//!
//! The epoch is the fencing token. Whoever holds the `pool` lease sends its
//! epoch with every block request, and the disk servers refuse writes that
//! carry an epoch older than the newest one they know of. So a writer that
//! lost its lease (paused, partitioned) can't damage the pool even if it
//! doesn't know yet that it lost it.
//!
//! Everything here is deterministic: the leader stamps `now_ms` into each
//! request before proposing it, so every replica computes the same result.

use crate::types::{
    DatasetName, Epoch, Holder, HolderRole, Holding, LeaseRef, LeaseResource, MetaslabIdx, NodeId,
    VmName,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// The resource a pool writer (the committer) leases.
pub const POOL: LeaseResource = LeaseResource::Pool;

/// The resource the NFSv4 state owner leases (see `crate::nfs::v4`).
pub const NFS4: LeaseResource = LeaseResource::Nfs4;

pub use crate::types::Domain;

/// `attached`'s nodes as their names (see `crate::types::node_name`).
mod attached_names {
    use crate::types::{DatasetName, NodeId, node_name::Named};
    use serde::{Deserialize, Deserializer, Serializer};
    use std::collections::BTreeMap;

    pub fn serialize<S: Serializer>(
        m: &BTreeMap<DatasetName, Vec<NodeId>>,
        s: S,
    ) -> Result<S::Ok, S::Error> {
        s.collect_map(
            m.iter()
                .map(|(k, v)| (k, v.iter().map(|n| Named(*n)).collect::<Vec<_>>())),
        )
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        d: D,
    ) -> Result<BTreeMap<DatasetName, Vec<NodeId>>, D::Error> {
        Ok(BTreeMap::<DatasetName, Vec<Named>>::deserialize(d)?
            .into_iter()
            .map(|(k, v)| (k, v.into_iter().map(|n| n.0).collect()))
            .collect())
    }
}

/// Who may write a metaslab's data, and since which epoch.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum MetaslabGrant {
    /// Lent to writer lease `writer` (`writer/<node>` at its epoch);
    /// `epoch` (the lend's) fences the metaslab's data.
    ///
    /// `from` (in both): the epoch of the grant this one replaced (none:
    /// the first), so a resent `Lend` or `Return` can tell it already
    /// happened (audit R4d).
    Lent {
        writer: LeaseRef,
        epoch: Epoch,
        #[serde(default)]
        from: Epoch,
    },
    /// Back with the committer since `epoch`.
    Returned {
        epoch: Epoch,
        #[serde(default)]
        from: Epoch,
    },
}

impl MetaslabGrant {
    /// The epoch of the lend or return.
    pub fn epoch(&self) -> Epoch {
        match self {
            MetaslabGrant::Lent { epoch, .. } | MetaslabGrant::Returned { epoch, .. } => *epoch,
        }
    }

    /// The writer lease it's lent to.
    pub fn writer(&self) -> Option<&LeaseRef> {
        match self {
            MetaslabGrant::Lent { writer, .. } => Some(writer),
            MetaslabGrant::Returned { .. } => None,
        }
    }

    /// What a disk server needs of it.
    pub fn fence(&self) -> crate::types::Grant {
        match self {
            MetaslabGrant::Lent { epoch, .. } => crate::types::Grant::Lent(*epoch),
            MetaslabGrant::Returned { epoch, .. } => crate::types::Grant::Returned(*epoch),
        }
    }
}

/// A change to the cluster state. Callers propose these (see
/// `crate::cluster::Cluster::propose`); the leader stamps them into a
/// [`Request`].
/// The longest lease a [`LeaseOp`] can ask for. Leases are renewed every
/// third of `LEASE_TTL` (10 s), so this is far more than any real holder
/// asks for. It bounds what a client can send: an unbounded `ttl_ms` would
/// overflow `now_ms + ttl_ms` in `apply`, on every node and on every replay
/// of the log (structural triage I-16).
pub const MAX_LEASE_TTL_MS: u64 = 10 * 60 * 1000;

/// When a lease granted or renewed at `now_ms` for `ttl_ms` expires.
/// `ttl_ms` is clamped to [`MAX_LEASE_TTL_MS`], so this never overflows.
pub fn lease_expiry(now_ms: u64, ttl_ms: u64) -> u64 {
    now_ms.saturating_add(ttl_ms.min(MAX_LEASE_TTL_MS))
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum LeaseOp {
    Acquire {
        resource: LeaseResource,
        owner: String,
        holder: Holder,
        ttl_ms: u64,
    },
    /// Extend `holder`'s `resource` lease (even past expiry, as long as
    /// nobody took it in between).
    Renew {
        resource: LeaseResource,
        holder: Holding,
        ttl_ms: u64,
    },
    Release {
        resource: LeaseResource,
        holder: Holding,
    },
    /// Hand a lease straight to another owner: applied only if `from`
    /// holds the live `resource` lease. `to_owner` gets it at a new epoch
    /// in the same step, so it's never free in between (a plain release
    /// and acquire would let any other node take it), and the new epoch
    /// fences whatever the old holder still tries to write.
    Transfer {
        resource: LeaseResource,
        from: Holding,
        to_owner: String,
        to_holder: Holder,
        ttl_ms: u64,
    },
    /// The NFSv4 state owner (`nfs`, the `nfs4` lease holder) records that
    /// NFSv4 client `client` (its owner string, hex) has state that may be
    /// reclaimed after a failover, or (`present: false`) that it hasn't any
    /// more.
    NfsClient {
        client: String,
        present: bool,
        nfs: Holding,
    },
    /// The committer (`pool`, the current `pool` holder) lends metaslab
    /// `idx` to writer lease `writer`, if its grant is still the one of
    /// epoch `after` (none: never granted). Sent again after it was
    /// applied, it's answered as the first time; after anything else
    /// happened to the metaslab, refused (audit R4d).
    Lend {
        idx: MetaslabIdx,
        writer: LeaseRef,
        pool: Holding,
        #[serde(default)]
        after: Epoch,
    },
    /// The committer takes metaslab `idx` back from the lend of epoch
    /// `lend`. Idempotent like `Lend`.
    Return {
        idx: MetaslabIdx,
        pool: Holding,
        #[serde(default)]
        lend: Epoch,
    },
    /// `Return`, but on the committer's own initiative (its writer looked
    /// gone): admitted only if the lend's writer lease isn't live as of the
    /// cluster's clock, so a committer whose view lags (or whose clock
    /// runs ahead) can't take a live writer's metaslab (structural triage
    /// I-13). Idempotent like `Return`.
    Reclaim {
        idx: MetaslabIdx,
        pool: Holding,
        lend: Epoch,
    },
    /// Whether VM `name` should be running (see `crate::vm`). Only the
    /// intent: what actually runs is whatever libvirt says on the node that
    /// holds the VM's disk.
    SetVm { name: VmName, running: bool },
    /// The key S3/SQS access keys are derived with (see
    /// `crate::frontend::keys`): set once, by whichever node asks first.
    SetServiceKey { key: String },
    /// The nodes volume `volume` is attached to (exported on), most
    /// preferred writer first; empty: back to its own placement. Only
    /// intent: who writes it is still its `ds/` lease (see `crate::agent`).
    SetAttached {
        volume: DatasetName,
        #[serde(with = "crate::types::node_name::vec")]
        nodes: Vec<NodeId>,
    },
    /// Attach `volume` to `node` too (last in its list), or (`on: false`)
    /// no longer: one node at a time, so callers attaching different nodes
    /// at once (a CSI attacher) don't undo each other.
    Attach {
        volume: DatasetName,
        #[serde(with = "crate::types::node_name")]
        node: NodeId,
        on: bool,
    },
    /// A live migration of VM `vm` from node `from` to `to` begins: its
    /// intent, written before its volumes are attached to both, so it can
    /// be finished by whoever is left if the source restarts or is gone
    /// (see [`MigrationRecord`]). Refused while another migration of the
    /// VM is recorded; the same one again is answered as the first time.
    BeginMigration {
        vm: VmName,
        #[serde(with = "crate::types::node_name")]
        from: NodeId,
        #[serde(with = "crate::types::node_name")]
        to: NodeId,
        volumes: Vec<DatasetName>,
    },
    /// VM `vm`'s migration from `from` to `to` is over (its volumes
    /// detached from both nodes, or it moves cold). Refused if the
    /// recorded one is another; none recorded: already over.
    EndMigration {
        vm: VmName,
        #[serde(with = "crate::types::node_name")]
        from: NodeId,
        #[serde(with = "crate::types::node_name")]
        to: NodeId,
    },
    /// A change to the cluster CA (see `crate::pki`). Proposed only by the
    /// CA service in-process; `/api/v1/cluster/lease` refuses it from
    /// outside.
    Pki(crate::pki::PkiOp),
    /// Put node `node` in maintenance (`Some`: see [`Cordon`]) or take it
    /// out (`None`). Only intent: the agents act on it (MAINT-2).
    Cordon {
        #[serde(with = "crate::types::node_name")]
        node: NodeId,
        cordon: Option<Cordon>,
    },
}

/// A node in maintenance (`ClusterState::cordoned`, MAINT-2).
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[serde(rename_all = "kebab-case")]
pub enum Cordon {
    /// Nothing new is placed on it; what runs there stays.
    Cordon,
    /// Cordoned, and what runs there is moved off (live where it can be).
    Drain,
    /// Draining because it is shutting down (MAINT-1): the node lifts it
    /// itself when it starts again.
    Shutdown,
}

impl Cordon {
    /// What runs there moves off.
    pub fn drains(self) -> bool {
        self != Cordon::Cordon
    }
}

impl std::fmt::Display for Cordon {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Cordon::Cordon => "cordoned",
            Cordon::Drain => "draining",
            Cordon::Shutdown => "shutting down",
        })
    }
}

impl LeaseOp {
    /// Stamp with the leader's clock, ready to propose.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn stamp(self, now_ms: u64) -> Request {
        Request { op: self, now_ms }
    }
}

/// A command proposed through Raft: an op and the leader's clock when it
/// was proposed, so every replica computes the same result.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct Request {
    pub op: LeaseOp,
    pub now_ms: u64,
}

/// A live migration under way (`ClusterState::migrations`): only its
/// intent. Where the guest runs is libvirt's to say, and who writes the
/// volumes is their `ds/` leases'.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct MigrationRecord {
    /// The node it migrates from (which writes the record and attaches
    /// the volumes to both).
    #[serde(with = "crate::types::node_name")]
    pub from: NodeId,
    #[serde(with = "crate::types::node_name")]
    pub to: NodeId,
    pub volumes: Vec<DatasetName>,
    /// When it began.
    pub since_ms: u64,
}

/// What applying a [`Request`] produced.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, Default)]
pub enum Response {
    /// The caller holds the lease at `epoch` until `expires_ms`.
    Granted {
        epoch: Epoch,
        expires_ms: u64,
    },
    /// Someone else holds it.
    Held {
        owner: String,
        holder: Holder,
        expires_ms: u64,
    },
    /// The caller's lease is gone (taken over, or released).
    Lost,
    Released,
    /// A metaslab lend/return went through; `epoch` fences its data now.
    Fenced {
        epoch: Epoch,
    },
    /// A lend/return was refused (not the committer, writer not live, ...).
    Refused(String),
    /// Refused because it was made from an earlier state, which changed
    /// since (a CA rekey: `PkiRefusal::Stale`): made again, it may go
    /// through.
    Stale(String),
    /// An NFSv4 client record was written.
    Recorded,
    /// Raft-internal entries (blank, membership).
    #[default]
    None,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct Lease {
    pub owner: String,
    pub holder: Holder,
    pub epoch: Epoch,
    pub expires_ms: u64,
    pub released: bool,
}

impl Lease {
    /// Held (not released, not expired) at `now_ms`.
    pub fn is_live(&self, now_ms: u64) -> bool {
        !self.released && self.expires_ms > now_ms
    }
}

/// The replicated cluster state: what any reader may see
/// ([`ClusterStateView`], which it derefs to), and its secrets.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq, Eq)]
pub struct ClusterState {
    /// Everything but the secrets (stored flattened: the JSON is one object).
    #[serde(flatten)]
    pub view: ClusterStateView,
    /// The key S3/SQS secrets are derived with (hex), once some node made
    /// one.
    #[serde(default)]
    pub service_key: Option<String>,
    /// The cluster CA, once `raidish ca init`'s state is committed (see
    /// `crate::pki`). Sealed keys only, but still not for every reader:
    /// `Status` carries a `PkiView` instead. In an `Arc`, so cloning the
    /// state (every agent tick) stays cheap.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pki: Option<std::sync::Arc<crate::pki::PkiState>>,
}

impl std::ops::Deref for ClusterState {
    type Target = ClusterStateView;
    fn deref(&self) -> &ClusterStateView {
        &self.view
    }
}

impl std::ops::DerefMut for ClusterState {
    fn deref_mut(&mut self) -> &mut ClusterStateView {
        &mut self.view
    }
}

/// The cluster state without its secrets (the service key, the CA's
/// sealed keys): what `Status` carries to any reader. A separate type, so
/// a secret can't reach the wire by a caller forgetting to clear it.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq, Eq)]
pub struct ClusterStateView {
    /// The newest epoch handed out (none yet: `Epoch::NONE`).
    pub epoch: Epoch,
    /// The newest leader time applied: the state machine's clock. It never
    /// goes back, so a new leader whose clock is behind can't un-expire a
    /// lease (or extend one) by stamping an earlier time (audit R3a). A
    /// leader clock far *ahead* still expires leases early: bounded clock
    /// skew between nodes (well under a lease's safety margin) is assumed.
    #[serde(default)]
    pub clock_ms: u64,
    /// Every resource ever leased. Released or expired leases stay, so the
    /// resource's last epoch is never forgotten.
    pub leases: BTreeMap<LeaseResource, Lease>,
    /// Metaslabs ever lent, by index. Never forgotten, like leases.
    #[serde(default)]
    pub metaslabs: BTreeMap<MetaslabIdx, MetaslabGrant>,
    /// NFSv4 clients that may reclaim state after a state owner failover:
    /// owner string (hex) → when recorded.
    #[serde(default)]
    pub nfs_clients: BTreeMap<String, u64>,
    /// VMs that should be running: name → when that was asked. Absent:
    /// stopped (see `crate::vm`).
    #[serde(default)]
    pub vms: BTreeMap<VmName, u64>,
    /// Volumes attached to several nodes at once (a live migration, a
    /// multi-node block volume): name → nodes. Absent: placed as usual.
    #[serde(default, with = "attached_names")]
    pub attached: BTreeMap<DatasetName, Vec<NodeId>>,
    /// Live migrations under way, by VM: recorded before their volumes
    /// are attached to both nodes, cleared once they're detached again
    /// (structural triage I-29: a source that restarts mid-way must not
    /// leave them attached to both for ever).
    #[serde(default)]
    pub migrations: BTreeMap<VmName, MigrationRecord>,
    /// Nodes in maintenance (MAINT-2): node name → how. Absent: in use.
    #[serde(
        default,
        skip_serializing_if = "BTreeMap::is_empty",
        with = "crate::types::node_name::keys"
    )]
    pub cordoned: BTreeMap<NodeId, Cordon>,
}

impl ClusterStateView {
    /// Epoch of the newest `pool` grant: block writes older than this are stale.
    pub fn pool_epoch(&self) -> Epoch {
        self.leases.get(&POOL).map_or(Epoch::NONE, |l| l.epoch)
    }

    /// The epoch that fences writes to `domain`: the pool lease for the pool
    /// and metaslabs the committer keeps, the lend for lent metaslabs.
    pub fn fence_epoch(&self, domain: Domain) -> Epoch {
        match domain {
            Domain::Pool => self.pool_epoch(),
            Domain::Metaslab(i) => match self.metaslabs.get(&i) {
                Some(MetaslabGrant::Lent { epoch, .. }) => *epoch,
                Some(MetaslabGrant::Returned { epoch, .. }) => (*epoch).max(self.pool_epoch()),
                None => self.pool_epoch(),
            },
        }
    }

    /// The writer lease `idx` is lent to (and its epoch), if any.
    pub fn lent_to(&self, idx: MetaslabIdx) -> Option<&LeaseRef> {
        self.metaslabs.get(&idx).and_then(MetaslabGrant::writer)
    }

    /// The live lease on `resource`, if any.
    pub fn live_lease(&self, resource: &LeaseResource, now_ms: u64) -> Option<&Lease> {
        // Never earlier than the cluster's own clock: a reader whose clock
        // lags must not see a lease the cluster has expired as live.
        let now_ms = now_ms.max(self.clock_ms);
        self.leases.get(resource).filter(|l| l.is_live(now_ms))
    }

    /// The node whose lease `resource` is (live), if a node's.
    pub fn holder_node(&self, resource: &LeaseResource, now_ms: u64) -> Option<NodeId> {
        self.live_lease(resource, now_ms)?.holder.node
    }

    /// The node running dataset `name` (its agent holding its live `ds/`
    /// lease). Not the committer replaying a gone writer's log: that holds
    /// the lease, but runs nothing (see [`Self::dataset_held`]).
    pub fn dataset_node(&self, name: &DatasetName, now_ms: u64) -> Option<NodeId> {
        let l = self.live_lease(&LeaseResource::dataset(name), now_ms)?;
        match l.holder.role {
            HolderRole::Agent => l.holder.node,
            _ => None,
        }
    }

    /// Whether anyone (an agent, or the committer replaying) holds dataset
    /// `name`'s live `ds/` lease: who'd run it must wait for them.
    pub fn dataset_held(&self, name: &DatasetName, now_ms: u64) -> bool {
        self.live_lease(&LeaseResource::dataset(name), now_ms)
            .is_some()
    }

    /// The nodes whose agents are running (hold their live `node/` lease),
    /// with their leases.
    /// How node `node` is in maintenance, if it is (MAINT-2).
    pub fn cordon(&self, node: NodeId) -> Option<Cordon> {
        self.cordoned.get(&node).copied()
    }

    pub fn live_nodes(&self, now_ms: u64) -> impl Iterator<Item = (NodeId, &Lease)> {
        let now_ms = now_ms.max(self.clock_ms);
        self.leases.iter().filter_map(move |(r, l)| match r {
            LeaseResource::Node(n) if l.is_live(now_ms) => Some((*n, l)),
            _ => None,
        })
    }

    /// Does `holder` hold the live `resource` lease?
    pub fn holds(&self, resource: &LeaseResource, holder: &Holding, now_ms: u64) -> bool {
        self.live_lease(resource, now_ms)
            .is_some_and(|l| l.epoch == holder.epoch && l.owner == holder.owner)
    }

    /// Is `lease` (whoever holds it) live?
    pub fn is_live(&self, lease: &LeaseRef, now_ms: u64) -> bool {
        self.live_lease(&lease.resource, now_ms)
            .is_some_and(|l| l.epoch == lease.epoch)
    }
}

impl ClusterState {
    /// Apply `req` where no CA certificates can be checked: CA ops that
    /// need one are refused (see [`Self::apply_with`]).
    pub fn apply(&mut self, req: &Request) -> Response {
        self.apply_with(req, &crate::pki::NoCertChecker)
    }

    /// Apply `req`, checking CA certificates with `checker` (every Raft
    /// replica uses the same one, so they all agree).
    pub fn apply_with(&mut self, req: &Request, checker: &dyn crate::pki::CertChecker) -> Response {
        self.view.clock_ms = self.view.clock_ms.max(req.now_ms);
        let now_ms = self.view.clock_ms;
        match &req.op {
            LeaseOp::Lend {
                idx,
                writer,
                pool,
                after,
            } => {
                if !self.holds(&POOL, pool, now_ms) {
                    return Response::Refused("not the committer".into());
                }
                let current = self.view.metaslabs.get(idx);
                if let Some(MetaslabGrant::Lent {
                    writer: w,
                    epoch,
                    from,
                }) = current
                {
                    // This very lend, sent again: answered as the first time.
                    if w == writer && from == after {
                        return Response::Fenced { epoch: *epoch };
                    }
                    return Response::Refused(format!(
                        "metaslab {} is lent to {}",
                        idx, w.resource
                    ));
                }
                let now = current.map_or(Epoch::NONE, MetaslabGrant::epoch);
                if now != *after {
                    return Response::Refused(format!(
                        "metaslab {} changed hands (its grant is of epoch {}, not {})",
                        idx, now, after
                    ));
                }
                if !self.is_live(writer, now_ms) {
                    return Response::Refused(format!("{} is not live", writer));
                }
                self.view.epoch = self.view.epoch.next();
                self.view.metaslabs.insert(
                    *idx,
                    MetaslabGrant::Lent {
                        writer: writer.clone(),
                        epoch: self.view.epoch,
                        from: *after,
                    },
                );
                Response::Fenced {
                    epoch: self.view.epoch,
                }
            }
            LeaseOp::Return { idx, pool, lend } | LeaseOp::Reclaim { idx, pool, lend } => {
                if !self.holds(&POOL, pool, now_ms) {
                    return Response::Refused("not the committer".into());
                }
                let reclaim = matches!(req.op, LeaseOp::Reclaim { .. });
                match self.view.metaslabs.get(idx) {
                    // Its exact lease: expired, released, or superseded
                    // (a writer restarted at a new epoch) all count as gone.
                    Some(MetaslabGrant::Lent { epoch, writer, .. })
                        if epoch == lend && reclaim && self.is_live(writer, now_ms) =>
                    {
                        return Response::Refused(format!(
                            "metaslab {}'s writer {} is live",
                            idx, writer
                        ));
                    }
                    Some(MetaslabGrant::Lent { epoch, .. }) if epoch == lend => {}
                    // This very return, sent again.
                    Some(MetaslabGrant::Returned { epoch, from }) if from == lend => {
                        return Response::Fenced { epoch: *epoch };
                    }
                    other => {
                        return Response::Refused(format!(
                            "metaslab {} isn't on the lend of epoch {} ({:?})",
                            idx, lend, other
                        ));
                    }
                }
                self.view.epoch = self.view.epoch.next();
                self.view.metaslabs.insert(
                    *idx,
                    MetaslabGrant::Returned {
                        epoch: self.view.epoch,
                        from: *lend,
                    },
                );
                Response::Fenced {
                    epoch: self.view.epoch,
                }
            }
            LeaseOp::Acquire {
                resource,
                owner,
                holder,
                ttl_ms,
            } => {
                let expires_ms = lease_expiry(now_ms, *ttl_ms);
                match self.view.leases.get_mut(resource) {
                    Some(l) if l.is_live(now_ms) && l.owner != *owner => Response::Held {
                        owner: l.owner.clone(),
                        holder: l.holder.clone(),
                        expires_ms: l.expires_ms,
                    },
                    // Asking again for a lease we hold: same epoch, extended.
                    Some(l) if l.is_live(now_ms) => {
                        l.expires_ms = l.expires_ms.max(expires_ms);
                        Response::Granted {
                            epoch: l.epoch,
                            expires_ms: l.expires_ms,
                        }
                    }
                    _ => {
                        self.view.epoch = self.view.epoch.next();
                        self.view.leases.insert(
                            resource.clone(),
                            Lease {
                                owner: owner.clone(),
                                holder: holder.clone(),
                                epoch: self.view.epoch,
                                expires_ms,
                                released: false,
                            },
                        );
                        Response::Granted {
                            epoch: self.view.epoch,
                            expires_ms,
                        }
                    }
                }
            }
            LeaseOp::Renew {
                resource,
                holder,
                ttl_ms,
            } => match self.view.leases.get_mut(resource) {
                // Renewing after expiry is fine as long as nobody took the
                // lease in between: the epoch is unchanged, so nobody else
                // can have written.
                Some(l) if l.owner == holder.owner && l.epoch == holder.epoch && !l.released => {
                    l.expires_ms = l.expires_ms.max(lease_expiry(now_ms, *ttl_ms));
                    Response::Granted {
                        epoch: l.epoch,
                        expires_ms: l.expires_ms,
                    }
                }
                _ => Response::Lost,
            },
            LeaseOp::Release { resource, holder } => match self.view.leases.get_mut(resource) {
                Some(l) if l.owner == holder.owner && l.epoch == holder.epoch => {
                    l.released = true;
                    Response::Released
                }
                _ => Response::Lost,
            },
            LeaseOp::Transfer {
                resource,
                from,
                to_owner,
                to_holder,
                ttl_ms,
            } => {
                if to_owner.is_empty() || *to_owner == from.owner {
                    return Response::Refused("no new owner to transfer to".into());
                }
                if self.holds(resource, from, now_ms) {
                    self.view.epoch = self.view.epoch.next();
                    let expires_ms = lease_expiry(now_ms, *ttl_ms);
                    self.view.leases.insert(
                        resource.clone(),
                        Lease {
                            owner: to_owner.clone(),
                            holder: to_holder.clone(),
                            epoch: self.view.epoch,
                            expires_ms,
                            released: false,
                        },
                    );
                    return Response::Granted {
                        epoch: self.view.epoch,
                        expires_ms,
                    };
                }
                match self.view.leases.get(resource) {
                    // The same transfer again (clients send every request to
                    // every node, see `LeaseClient::call`): it went through.
                    Some(l)
                        if l.owner == *to_owner && l.epoch > from.epoch && l.is_live(now_ms) =>
                    {
                        Response::Granted {
                            epoch: l.epoch,
                            expires_ms: l.expires_ms,
                        }
                    }
                    _ => Response::Lost,
                }
            }
            LeaseOp::NfsClient {
                client,
                present,
                nfs,
            } => {
                if !self.holds(&NFS4, nfs, now_ms) {
                    return Response::Refused("not the NFSv4 state owner".into());
                }
                if *present {
                    self.view.nfs_clients.insert(client.clone(), now_ms);
                } else {
                    self.view.nfs_clients.remove(client);
                }
                Response::Recorded
            }
            LeaseOp::SetVm { name, running } => {
                if *running {
                    self.view.vms.insert(name.clone(), now_ms);
                } else {
                    self.view.vms.remove(name);
                }
                Response::Recorded
            }
            LeaseOp::SetAttached { volume, nodes } => {
                if nodes.is_empty() {
                    self.view.attached.remove(volume);
                } else {
                    let mut seen = Vec::new();
                    for n in nodes {
                        if !seen.contains(n) {
                            seen.push(*n);
                        }
                    }
                    self.view.attached.insert(volume.clone(), seen);
                }
                Response::Recorded
            }
            LeaseOp::Attach { volume, node, on } => {
                let nodes = self.view.attached.entry(volume.clone()).or_default();
                match on {
                    true if !nodes.contains(node) => nodes.push(*node),
                    true => {}
                    false => nodes.retain(|n| n != node),
                }
                if nodes.is_empty() {
                    self.view.attached.remove(volume);
                }
                Response::Recorded
            }
            LeaseOp::BeginMigration {
                vm,
                from,
                to,
                volumes,
            } => match self.view.migrations.get(vm) {
                Some(m) if m.from == *from && m.to == *to && m.volumes == *volumes => {
                    Response::Recorded
                }
                Some(m) => Response::Refused(format!(
                    "VM '{}' is migrating from {} to {}",
                    vm, m.from, m.to
                )),
                None => {
                    self.view.migrations.insert(
                        vm.clone(),
                        MigrationRecord {
                            from: *from,
                            to: *to,
                            volumes: volumes.clone(),
                            since_ms: now_ms,
                        },
                    );
                    Response::Recorded
                }
            },
            LeaseOp::EndMigration { vm, from, to } => match self.view.migrations.get(vm) {
                Some(m) if m.from == *from && m.to == *to => {
                    self.view.migrations.remove(vm);
                    Response::Recorded
                }
                Some(m) => Response::Refused(format!(
                    "VM '{}' is migrating from {} to {}",
                    vm, m.from, m.to
                )),
                None => Response::Recorded,
            },
            LeaseOp::SetServiceKey { key } => {
                if self.service_key.is_none() {
                    self.service_key = Some(key.clone());
                }
                Response::Recorded
            }
            LeaseOp::Pki(op) => match crate::pki::apply(&mut self.pki, op, now_ms, checker) {
                Ok(()) => Response::Recorded,
                Err(crate::pki::PkiRefusal::Stale(e)) => Response::Stale(e),
                Err(crate::pki::PkiRefusal::Invalid(e)) => Response::Refused(e),
            },
            LeaseOp::Cordon { node, cordon } => {
                match cordon {
                    Some(c) => {
                        self.view.cordoned.insert(*node, *c);
                    }
                    None => {
                        self.view.cordoned.remove(node);
                    }
                }
                Response::Recorded
            }
        }
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct MemberView {
    pub id: NodeId,
    /// None for the node that answered.
    pub addr: Option<String>,
    pub disks: Vec<usize>,
}

/// `GET /api/v1/cluster/status` (what `raidish cluster status` prints).
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct Status {
    /// The node that answered (name and id).
    pub node: String,
    pub id: NodeId,
    pub leader: Option<NodeId>,
    pub term: u64,
    pub members: Vec<MemberView>,
    pub fingerprint: String,
    /// The state, without its secrets.
    pub state: ClusterStateView,
    pub now_ms: u64,
    /// The answering node has Raft state (a log or a vote).
    #[serde(default)]
    pub initialized: bool,
    /// Its last log index. A group that never elected a leader has only
    /// the initial membership entry (index 0): nothing was ever committed.
    #[serde(default)]
    pub last_log_index: Option<u64>,
    /// It votes: false while it catches up after losing its state.
    #[serde(default)]
    pub voting: bool,
    /// The cluster CA as any reader may see it (`state.pki` is left out).
    #[serde(default)]
    pub pki: Option<crate::pki::PkiView>,
}

impl Status {
    /// The member serving pool disk `disk`.
    pub fn owner_of(&self, disk: usize) -> Option<&MemberView> {
        self.members.iter().find(|m| m.disks.contains(&disk))
    }
}
