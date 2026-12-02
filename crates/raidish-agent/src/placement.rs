//! Where each volume belongs: the placement rules (`place`, `place_on`,
//! `place_attached`) and one tick's look at the cluster (`Placement`).

use crate::Agent;
use crate::inode::{DatasetProps, Transport};
use crate::types::DatasetName;
use crate::vms::VmDemand;
use crate::volume::VolumeInfo;
use std::collections::{BTreeMap, BTreeSet};

/// Which node should run a volume, given who runs it now (`holder`) and
/// which nodes are live. None: nowhere. Nodes in `avoid` (cordoned,
/// MAINT-2) aren't chosen for it unless no other will do.
pub fn place(
    props: &DatasetProps,
    holder: Option<&str>,
    live: &BTreeSet<String>,
    avoid: &BTreeSet<String>,
) -> Option<String> {
    props.automount?;
    place_on(props, holder, live, avoid)
}

/// Which node should write a volume attached to `attached` (see
/// `ClusterState::attached`; empty: not attached anywhere in particular,
/// so `place`). The writer is always one of the attached nodes: the one
/// writing it now while it stays attached and live (moving it would mean a
/// handoff for nothing), else the one it's asked to move to, else the
/// first live one (not in `avoid`, if any is).
pub fn place_attached(
    props: &DatasetProps,
    holder: Option<&str>,
    live: &BTreeSet<String>,
    attached: &[String],
    avoid: &BTreeSet<String>,
) -> Option<String> {
    if attached.is_empty() {
        return place(props, holder, live, avoid);
    }
    props.automount?;
    if !props.enabled {
        return None;
    }
    let ok = |n: &str| live.contains(n) && attached.iter().any(|a| a == n);
    if let Some(m) = &props.move_to
        && ok(m)
        && !avoid.contains(m)
    {
        return Some(m.clone());
    }
    if let Some(h) = holder
        && ok(h)
    {
        return Some(h.to_string());
    }
    attached
        .iter()
        .find(|n| live.contains(*n) && !avoid.contains(*n))
        .or_else(|| attached.iter().find(|n| live.contains(*n)))
        .cloned()
}

/// Which of the `live` nodes should run a dataset (enabled, by its node
/// list), given who runs it now. A holder keeps it; anything newly placed
/// goes to a node not in `avoid` (cordoned) if one will do, and only
/// otherwise to one that is: a cordon never leaves a dataset nowhere. Nor
/// is it moved (`move_to`) to one.
pub fn place_on(
    props: &DatasetProps,
    holder: Option<&str>,
    live: &BTreeSet<String>,
    avoid: &BTreeSet<String>,
) -> Option<String> {
    if !props.enabled {
        return None;
    }
    let allowed = |n: &str| props.nodes.is_empty() || props.nodes.iter().any(|x| x == n);
    if let Some(m) = &props.move_to
        && live.contains(m)
        && allowed(m)
        && !avoid.contains(m)
    {
        return Some(m.clone());
    }
    if let Some(h) = holder
        && live.contains(h)
        && allowed(h)
    {
        return Some(h.to_string());
    }
    let first = |ok: &dyn Fn(&str) -> bool| {
        if props.nodes.is_empty() {
            // Any node: the lowest (node-2 before node-10).
            live.iter()
                .filter(|n| ok(n))
                .min_by_key(|n| (n.len(), n.as_str()))
                .cloned()
        } else {
            props
                .nodes
                .iter()
                .find(|n| live.contains(*n) && ok(n))
                .cloned()
        }
    };
    first(&|n| !avoid.contains(n)).or_else(|| first(&|_| true))
}

/// Where one tick wants each volume, from one look at the cluster state.
#[derive(Clone)]
pub(crate) struct Placement {
    /// This node.
    pub(crate) me: String,
    pub(crate) state: crate::cluster::state::ClusterState,
    pub(crate) now: u64,
    /// Nodes whose agents hold their `node/` lease.
    pub(crate) live: BTreeSet<String>,
    /// Nodes in maintenance (MAINT-2): nothing new goes there.
    pub(crate) avoid: BTreeSet<String>,
    /// Peer I/O is on: volumes can be proxied and handed over.
    pub(crate) peer_on: bool,
    pub(crate) volumes: BTreeMap<DatasetName, VolumeInfo>,
    /// What the VMs here ask of the volumes (see `VmDemand`).
    pub(crate) vm: VmDemand,
}

impl Placement {
    pub(crate) fn volume(&self, name: &DatasetName) -> Option<&VolumeInfo> {
        self.volumes.get(name)
    }

    /// The node whose lease on volume `name` is live, if any.
    pub(crate) fn holder(&self, name: &DatasetName) -> Option<String> {
        self.state.dataset_node(name, self.now).map(str::to_string)
    }

    /// The nodes volume `name` is attached to (only with peer I/O: without
    /// it there's no proxying, so no point).
    pub(crate) fn attached(&self, name: &DatasetName) -> &[String] {
        match self.peer_on {
            true => self
                .state
                .attached
                .get(name.as_str())
                .map_or(&[], |v| v.as_slice()),
            false => &[],
        }
    }

    /// The node volume `name` (with settings `own`) should run on.
    pub(crate) fn target(&self, name: &DatasetName, own: &DatasetProps) -> Option<String> {
        if self.vm.migrating.contains(name) {
            return Some(self.me.clone());
        }
        let (props, holder) = match self.vm.place.get(name) {
            Some((p, h)) => (p, h.clone()),
            None => (own, self.holder(name)),
        };
        place_attached(
            props,
            holder.as_deref(),
            &self.live,
            self.attached(name),
            &self.avoid,
        )
    }

    /// How volume `name` (with settings `own`) is exported.
    pub(crate) fn transport(&self, name: &DatasetName, own: &DatasetProps) -> Option<Transport> {
        match self.vm.place.get(name) {
            Some((p, _)) => p.automount,
            None => own.automount,
        }
    }
}

impl Agent {
    /// Where `volumes` belong, from one look at the cluster state. What
    /// libvirt runs isn't in it yet (`VmDemand::saw`).
    pub(crate) fn placement(&self, volumes: Vec<VolumeInfo>) -> Placement {
        let state = self.cluster.status().state;
        let now = crate::cluster::now_ms();
        let live = state.live_nodes(now).map(|(n, _)| n.to_string()).collect();
        let avoid = state.cordoned.keys().cloned().collect();
        let volumes: BTreeMap<DatasetName, VolumeInfo> =
            volumes.into_iter().map(|v| (v.name.clone(), v)).collect();
        let vm = self.vm_demand(&volumes, &state, now);
        Placement {
            me: self.node.clone(),
            state,
            now,
            live,
            avoid,
            peer_on: self.peer.is_some(),
            volumes,
            vm,
        }
    }
}

/// Where a dataset (settings `props`, attached to `attached`) would go
/// were node `me` gone: placed afresh among the other `live` nodes, and
/// only to one not in `avoid` (cordoned). None: nowhere it may run.
pub(crate) fn elsewhere(
    props: &DatasetProps,
    attached: &[String],
    me: &str,
    live: &BTreeSet<String>,
    avoid: &BTreeSet<String>,
) -> Option<String> {
    let others: BTreeSet<String> = live.iter().filter(|n| *n != me).cloned().collect();
    let props = DatasetProps {
        move_to: None,
        ..props.clone()
    };
    place_attached(&props, None, &others, attached, avoid).filter(|n| !avoid.contains(n))
}

/// What draining this node (MAINT-2) still has to do, from one tick's look.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Drain {
    /// Volumes (a VM's anchor, for a VM's disks) to ask to move, and where:
    /// their `move_to` isn't set to anywhere that will take them yet.
    pub(crate) moves: Vec<(DatasetName, String)>,
    /// Asked to move already, not gone yet.
    pub(crate) moving: Vec<DatasetName>,
    /// Written here with nowhere else to go (no other live node, not
    /// cordoned, that it may run on): they stay until stopped.
    pub(crate) stuck: Vec<DatasetName>,
}

impl Drain {
    /// Nothing left to move off.
    pub(crate) fn done(&self) -> bool {
        self.moves.is_empty() && self.moving.is_empty()
    }
}

/// Where what's written here (`here`) should go to drain this node: each
/// volume, or for a VM's disk its VM's anchor (`anchor_of`: disk → anchor;
/// the VM and the rest of its disks follow the anchor, live where they
/// can), to where it would be placed were this node gone and the cordoned
/// ones avoided (`elsewhere`). Pure, so it's tested without a cluster.
pub(crate) fn plan_drain(
    p: &Placement,
    here: &dyn crate::volumes::VolumeView,
    anchor_of: &BTreeMap<DatasetName, DatasetName>,
) -> Drain {
    let open = |n: &str| n != p.me && p.live.contains(n) && !p.avoid.contains(n);
    let others: BTreeSet<String> = p.live.iter().filter(|n| **n != p.me).cloned().collect();
    let mut seen = BTreeSet::new();
    let mut d = Drain::default();
    for (name, _) in here.running() {
        let vm = anchor_of.get(&name);
        let key = vm.cloned().unwrap_or(name);
        if !seen.insert(key.clone()) {
            continue;
        }
        let Some(v) = p.volume(&key) else {
            continue;
        };
        // A VM's disks go over NBD, whatever the anchor's own setting.
        let props = match vm {
            Some(_) => DatasetProps {
                automount: Some(Transport::Nbd),
                ..v.props.clone()
            },
            None => v.props.clone(),
        };
        // Asked to move already, and to where it may go (an open node it's
        // allowed on, and attached to if it's attached anywhere): placement
        // will take it there. A `move_to` it may not go to is ignored by
        // placement, so it's asked again, to somewhere it may.
        if let Some(m) = props.move_to.as_deref()
            && open(m)
            && place_attached(&props, None, &others, p.attached(&key), &p.avoid).as_deref()
                == Some(m)
        {
            d.moving.push(key);
            continue;
        }
        match elsewhere(&props, p.attached(&key), &p.me, &p.live, &p.avoid) {
            Some(to) => d.moves.push((key, to)),
            None => d.stuck.push(key),
        }
    }
    d
}
