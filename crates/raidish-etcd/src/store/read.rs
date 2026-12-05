//! Reading the keyspace: lookups, ranges, compares, and request checks.

use super::*;

pub(super) fn secs(n: i64) -> Duration {
    Duration::from_secs(n.max(0) as u64)
}

/// Sub-responses carry the transaction's revision.
pub(super) fn fix_headers(rs: &mut [pb::ResponseOp], rev: i64) {
    for r in rs {
        match &mut r.response {
            Some(Response::ResponseRange(x)) => set_rev(&mut x.header, rev),
            Some(Response::ResponsePut(x)) => set_rev(&mut x.header, rev),
            Some(Response::ResponseDeleteRange(x)) => set_rev(&mut x.header, rev),
            Some(Response::ResponseTxn(x)) => {
                set_rev(&mut x.header, rev);
                fix_headers(&mut x.responses, rev);
            }
            None => {}
        }
    }
}

pub(super) fn set_rev(h: &mut Option<pb::ResponseHeader>, rev: i64) {
    if let Some(h) = h {
        h.revision = rev;
    }
}

pub(super) async fn read_meta<D: PoolDevice, R: Mutable>(t: &Txn<'_, D, R>) -> Result<Meta> {
    match t.get(META).await? {
        None => Ok(Meta::default()),
        Some(b) => dec(&b, "meta"),
    }
}

/// Every entry with a tree key in `[lo, hi)`.
pub(super) async fn scan<D: PoolDevice, R: Mutable>(
    t: &Txn<'_, D, R>,
    lo: Vec<u8>,
    hi: Vec<u8>,
) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let mut out = Vec::new();
    let mut from = Bound::Included(lo);
    loop {
        let b = match &from {
            Bound::Included(k) => Bound::Included(k.as_slice()),
            Bound::Excluded(k) => Bound::Excluded(k.as_slice()),
            Bound::Unbounded => Bound::Unbounded,
        };
        let page = t.range(b, Bound::Excluded(&hi), SCAN_CHUNK).await?;
        let n = page.len();
        let Some((last, _)) = page.last() else { break };
        from = Bound::Excluded(last.clone());
        out.extend(page);
        if n < SCAN_CHUNK {
            break;
        }
    }
    Ok(out)
}

pub(super) async fn hist_at<D: PoolDevice, R: Mutable>(
    t: &Txn<'_, D, R>,
    key: &[u8],
    main: i64,
    sub: i64,
) -> Result<Option<Hist>> {
    match t.get(&h_key(key, main, sub)).await? {
        None => Ok(None),
        Some(b) => Ok(Some(dec(&b, "history")?)),
    }
}

pub(super) fn kv_of(key: &[u8], main: i64, h: Hist) -> Option<mvccpb::KeyValue> {
    match h {
        Hist::Tombstone => None,
        Hist::Put {
            create,
            version,
            lease,
            value,
        } => Some(mvccpb::KeyValue {
            key: key.to_vec(),
            create_revision: create,
            mod_revision: main,
            version,
            value,
            lease,
        }),
    }
}

/// The value of `cur` (a live key).
pub(super) async fn current_kv<D: PoolDevice, R: Mutable>(
    t: &Txn<'_, D, R>,
    key: &[u8],
    cur: &Current,
) -> Result<mvccpb::KeyValue> {
    let value = match hist_at(t, key, cur.main, cur.sub).await? {
        Some(Hist::Put { value, .. }) => value,
        _ => {
            return Err(FileSystemError::InvalidArgument(format!(
                "etcd key {:?}: its current revision {}.{} is missing from its history",
                String::from_utf8_lossy(key),
                cur.main,
                cur.sub
            ))
            .into());
        }
    };
    Ok(mvccpb::KeyValue {
        key: key.to_vec(),
        create_revision: cur.create,
        mod_revision: cur.main,
        version: cur.version,
        value,
        lease: cur.lease,
    })
}

pub(super) async fn get_current<D: PoolDevice, R: Mutable>(
    t: &Txn<'_, D, R>,
    key: &[u8],
) -> Result<Option<Current>> {
    match t.get(&k_key(key)).await? {
        None => Ok(None),
        Some(b) => Ok(Some(dec(&b, "key")?)),
    }
}

/// The event for change `c` at `main.sub`.
pub(super) async fn event_at<D: PoolDevice, R: Mutable>(
    t: &Txn<'_, D, R>,
    c: &Change,
    main: i64,
    sub: i64,
    prev_kv: bool,
) -> Result<mvccpb::Event> {
    let now = hist_at(t, &c.key, main, sub).await?;
    let (ty, kv) = match now.and_then(|h| kv_of(&c.key, main, h)) {
        Some(kv) => (mvccpb::event::EventType::Put, kv),
        None => (
            mvccpb::event::EventType::Delete,
            mvccpb::KeyValue {
                key: c.key.clone(),
                mod_revision: main,
                ..Default::default()
            },
        ),
    };
    let prev = match (prev_kv, c.prev) {
        (true, Some((pm, ps))) => hist_at(t, &c.key, pm, ps)
            .await?
            .and_then(|h| kv_of(&c.key, pm, h)),
        _ => None,
    };
    Ok(mvccpb::Event {
        r#type: ty as i32,
        kv: Some(kv),
        prev_kv: prev,
    })
}

/// A key as a range sees it: its metadata, its value read later (only
/// for what's returned).
pub(super) struct Found {
    pub(super) key: Vec<u8>,
    pub(super) create: i64,
    pub(super) main: i64,
    pub(super) sub: i64,
    pub(super) version: i64,
    pub(super) lease: i64,
    /// Read already (history scans).
    pub(super) value: Option<Vec<u8>>,
}

/// The keys of `kr` as of revision `at` (None: as the tree has them now).
pub(super) async fn found<D: PoolDevice, R: Mutable>(
    t: &Txn<'_, D, R>,
    kr: &KeyRange,
    at: Option<i64>,
) -> Result<Vec<Found>> {
    let mut out = Vec::new();
    let Some(rev) = at else {
        if !kr.is_range() {
            if let Some(c) = get_current(t, &kr.start).await? {
                out.push(found_of(kr.start.clone(), c));
            }
            return Ok(out);
        }
        let (lo, hi) = kr.current_bounds();
        for (k, v) in scan(t, lo, hi).await? {
            let c: Current = dec(&v, "key")?;
            out.push(found_of(k[1..].to_vec(), c));
        }
        return Ok(out);
    };
    // At an earlier revision: each key's last history entry at or below it.
    let (lo, hi) = if kr.is_range() {
        kr.history_bounds()
    } else {
        let p = h_prefix(&kr.start);
        let hi = crate::kv::prefix_end(&p).unwrap();
        (p, hi)
    };
    let mut from = lo;
    // Each key's last entry at or below `rev` (entries come oldest first).
    let mut pending: Vec<(Vec<u8>, i64, i64, crate::btree::Val)> = Vec::new();
    let mut first = true;
    loop {
        let lo_b = if first {
            Bound::Included(from.as_slice())
        } else {
            Bound::Excluded(from.as_slice())
        };
        first = false;
        let page = t
            .range_raw(lo_b, Bound::Excluded(hi.as_slice()), SCAN_CHUNK)
            .await?;
        let n = page.len();
        let Some((lk, _)) = page.last() else { break };
        let next = lk.clone();
        for (k, v) in page {
            let Some((key, main, sub)) = parse_h(&k) else {
                continue;
            };
            if main > rev || !kr.contains(&key) {
                continue;
            }
            match pending.last_mut() {
                Some(l) if l.0 == key => *l = (key, main, sub, v),
                _ => pending.push((key, main, sub, v)),
            }
        }
        from = next;
        if n < SCAN_CHUNK {
            break;
        }
    }
    for (key, main, sub, v) in pending {
        let h: Hist = dec(&t.read_val(&v).await?, "history")?;
        if let Hist::Put {
            create,
            version,
            lease,
            value,
        } = h
        {
            out.push(Found {
                key,
                create,
                main,
                sub,
                version,
                lease,
                value: Some(value),
            });
        }
    }
    Ok(out)
}

pub(super) fn found_of(key: Vec<u8>, c: Current) -> Found {
    Found {
        key,
        create: c.create,
        main: c.main,
        sub: c.sub,
        version: c.version,
        lease: c.lease,
        value: None,
    }
}

pub(super) async fn range<D: PoolDevice, R: Mutable>(
    t: &Txn<'_, D, R>,
    meta: &Meta,
    cur: i64,
    r: &pb::RangeRequest,
) -> Result<pb::RangeResponse> {
    if r.key.is_empty() {
        return Err(EtcdError::EmptyKey);
    }
    let rev = if r.revision <= 0 { cur } else { r.revision };
    if rev > cur {
        return Err(EtcdError::FutureRev);
    }
    if rev < meta.compact {
        return Err(EtcdError::Compacted);
    }
    let kr = KeyRange::new(&r.key, &r.range_end);
    let at = (rev != cur).then_some(rev);
    let mut all = found(t, &kr, at).await?;
    let count = all.len() as i64;
    all.retain(|f| {
        (r.min_mod_revision == 0 || f.main >= r.min_mod_revision)
            && (r.max_mod_revision == 0 || f.main <= r.max_mod_revision)
            && (r.min_create_revision == 0 || f.create >= r.min_create_revision)
            && (r.max_create_revision == 0 || f.create <= r.max_create_revision)
    });
    let target = SortTarget::try_from(r.sort_target).unwrap_or(SortTarget::Key);
    let mut order = SortOrder::try_from(r.sort_order).unwrap_or(SortOrder::None);
    if order == SortOrder::None && target != SortTarget::Key {
        order = SortOrder::Ascend;
    }
    let need_values = !r.count_only && (!r.keys_only || target == SortTarget::Value);
    if target == SortTarget::Value {
        for f in all.iter_mut() {
            if f.value.is_none() {
                f.value = Some(value_of(t, f).await?);
            }
        }
    }
    match (target, order) {
        (_, SortOrder::None) | (SortTarget::Key, SortOrder::Ascend) => {}
        (SortTarget::Key, SortOrder::Descend) => all.reverse(),
        (target, order) => {
            all.sort_by(|a, b| {
                let o = match target {
                    SortTarget::Version => a.version.cmp(&b.version),
                    SortTarget::Create => a.create.cmp(&b.create),
                    SortTarget::Mod => a.main.cmp(&b.main),
                    SortTarget::Value => a.value.cmp(&b.value),
                    SortTarget::Key => a.key.cmp(&b.key),
                };
                if order == SortOrder::Descend {
                    o.reverse()
                } else {
                    o
                }
            });
        }
    }
    let mut more = false;
    if r.limit > 0 && all.len() > r.limit as usize {
        all.truncate(r.limit as usize);
        more = true;
    }
    let mut kvs = Vec::new();
    if !r.count_only {
        for mut f in all {
            let value = if !need_values || r.keys_only {
                Vec::new()
            } else {
                match f.value.take() {
                    Some(v) => v,
                    None => value_of(t, &f).await?,
                }
            };
            kvs.push(mvccpb::KeyValue {
                key: f.key,
                create_revision: f.create,
                mod_revision: f.main,
                version: f.version,
                value,
                lease: f.lease,
            });
        }
    }
    Ok(pb::RangeResponse {
        header: None,
        kvs,
        more,
        count,
    })
}

pub(super) async fn value_of<D: PoolDevice, R: Mutable>(
    t: &Txn<'_, D, R>,
    f: &Found,
) -> Result<Vec<u8>> {
    if let Some(v) = &f.value {
        return Ok(v.clone());
    }
    let c = Current {
        create: f.create,
        main: f.main,
        sub: f.sub,
        version: f.version,
        lease: f.lease,
    };
    Ok(current_kv(t, &f.key, &c).await?.value)
}

/// Whether every comparison holds (at the current state).
pub(super) async fn compares_hold<D: PoolDevice, R: Mutable>(
    t: &Txn<'_, D, R>,
    cs: &[pb::Compare],
) -> Result<bool> {
    for c in cs {
        let kr = KeyRange::new(&c.key, &c.range_end);
        let keys = found(t, &kr, None).await?;
        let target = CompareTarget::try_from(c.target).unwrap_or(CompareTarget::Version);
        if keys.is_empty() {
            if target == CompareTarget::Value {
                return Ok(false);
            }
            let zero = Found {
                key: c.key.clone(),
                create: 0,
                main: 0,
                sub: 0,
                version: 0,
                lease: 0,
                value: Some(Vec::new()),
            };
            if !compare_one(t, c, target, &zero).await? {
                return Ok(false);
            }
            continue;
        }
        for f in &keys {
            if !compare_one(t, c, target, f).await? {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

pub(super) async fn compare_one<D: PoolDevice, R: Mutable>(
    t: &Txn<'_, D, R>,
    c: &pb::Compare,
    target: CompareTarget,
    f: &Found,
) -> Result<bool> {
    use std::cmp::Ordering;
    let ord: Ordering = match (target, &c.target_union) {
        (CompareTarget::Version, Some(TargetUnion::Version(v))) => f.version.cmp(v),
        (CompareTarget::Create, Some(TargetUnion::CreateRevision(v))) => f.create.cmp(v),
        (CompareTarget::Mod, Some(TargetUnion::ModRevision(v))) => f.main.cmp(v),
        (CompareTarget::Lease, Some(TargetUnion::Lease(v))) => f.lease.cmp(v),
        (CompareTarget::Value, Some(TargetUnion::Value(v))) => {
            value_of(t, f).await?.as_slice().cmp(v.as_slice())
        }
        // A target with no (or the wrong) value: compare against zero, as
        // etcd does for the numeric ones.
        (CompareTarget::Version, _) => f.version.cmp(&0),
        (CompareTarget::Create, _) => f.create.cmp(&0),
        (CompareTarget::Mod, _) => f.main.cmp(&0),
        (CompareTarget::Lease, _) => f.lease.cmp(&0),
        (CompareTarget::Value, _) => value_of(t, f).await?.as_slice().cmp(&[][..]),
    };
    Ok(
        match CompareResult::try_from(c.result).unwrap_or(CompareResult::Equal) {
            CompareResult::Equal => ord == Ordering::Equal,
            CompareResult::Greater => ord == Ordering::Greater,
            CompareResult::Less => ord == Ordering::Less,
            CompareResult::NotEqual => ord != Ordering::Equal,
        },
    )
}

pub(super) fn check_put(r: &pb::PutRequest) -> Result<()> {
    if r.key.is_empty() {
        return Err(EtcdError::EmptyKey);
    }
    if r.ignore_value && !r.value.is_empty() {
        return Err(EtcdError::ValueProvided);
    }
    if r.ignore_lease && r.lease != 0 {
        return Err(EtcdError::LeaseProvided);
    }
    Ok(())
}

/// etcd's checks on a transaction: sizes, keys, and no key written twice
/// in a branch (nor put and deleted).
pub(super) fn check_txn(r: &pb::TxnRequest) -> Result<()> {
    if r.compare.len() > MAX_TXN_OPS
        || r.success.len() > MAX_TXN_OPS
        || r.failure.len() > MAX_TXN_OPS
    {
        return Err(EtcdError::TooManyOps);
    }
    for c in &r.compare {
        if c.key.is_empty() {
            return Err(EtcdError::EmptyKey);
        }
    }
    for branch in [&r.success, &r.failure] {
        for op in branch.iter() {
            match &op.request {
                Some(Request::RequestRange(q)) if q.key.is_empty() => {
                    return Err(EtcdError::EmptyKey);
                }
                Some(Request::RequestPut(p)) => check_put(p)?,
                Some(Request::RequestDeleteRange(d)) if d.key.is_empty() => {
                    return Err(EtcdError::EmptyKey);
                }
                Some(Request::RequestTxn(t)) => check_txn(t)?,
                _ => {}
            }
        }
        let mut puts = BTreeSet::new();
        let mut dels = Vec::new();
        branch_writes(branch, &mut puts, &mut dels)?;
        for d in &dels {
            for p in &puts {
                if d.contains(p) {
                    return Err(EtcdError::DuplicateKey);
                }
            }
        }
    }
    Ok(())
}

/// The keys a branch puts and the ranges it deletes (a nested
/// transaction's either branch).
pub(super) fn branch_writes(
    ops: &[pb::RequestOp],
    puts: &mut BTreeSet<Vec<u8>>,
    dels: &mut Vec<KeyRange>,
) -> Result<()> {
    for op in ops {
        match &op.request {
            Some(Request::RequestPut(p)) => {
                if !puts.insert(p.key.clone()) {
                    return Err(EtcdError::DuplicateKey);
                }
            }
            Some(Request::RequestDeleteRange(d)) => dels.push(KeyRange::new(&d.key, &d.range_end)),
            Some(Request::RequestTxn(t)) => {
                // Only one of its branches runs: each against ours.
                let mut best: Option<(BTreeSet<Vec<u8>>, Vec<KeyRange>)> = None;
                for b in [&t.success, &t.failure] {
                    let mut p = puts.clone();
                    let mut d = dels.clone();
                    branch_writes(b, &mut p, &mut d)?;
                    best = Some(match best {
                        None => (p, d),
                        Some((mut bp, mut bd)) => {
                            bp.extend(p);
                            bd.extend(d);
                            (bp, bd)
                        }
                    });
                }
                if let Some((p, d)) = best {
                    *puts = p;
                    *dels = d;
                }
            }
            _ => {}
        }
    }
    Ok(())
}

pub(crate) fn txn_is_read_only(r: &pb::TxnRequest) -> bool {
    pub(super) fn ro(ops: &[pb::RequestOp]) -> bool {
        ops.iter().all(|op| match &op.request {
            Some(Request::RequestRange(_)) | None => true,
            Some(Request::RequestTxn(t)) => ro(&t.success) && ro(&t.failure),
            _ => false,
        })
    }
    ro(&r.success) && ro(&r.failure) && !has_txn(&r.success) && !has_txn(&r.failure)
}

pub(super) fn has_txn(ops: &[pb::RequestOp]) -> bool {
    ops.iter()
        .any(|op| matches!(op.request, Some(Request::RequestTxn(_))))
}
