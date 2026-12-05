//! Changing the keyspace inside one transaction.

use super::*;

/// One write transaction on the keyspace: every change in it is at
/// revision `meta.rev + 1` (sub-revisions in order), all applied together.
pub(crate) struct Writer<'a, D: PoolDevice, R: Mutable> {
    pub(super) t: Txn<'a, D, R>,
    pub(super) max_key: usize,
    pub(super) meta: Meta,
    pub(super) start_meta: Meta,
    /// Changes made so far (the next sub-revision).
    pub(super) sub: i64,
    pub(super) leases_added: Vec<(i64, i64)>,
    pub(super) leases_removed: Vec<i64>,
}

impl<D: PoolDevice, R: Mutable> Writer<'_, D, R> {
    /// The revision reads in this transaction see.
    pub(super) fn cur_rev(&self) -> i64 {
        if self.sub > 0 {
            self.meta.rev + 1
        } else {
            self.meta.rev
        }
    }

    /// Apply it (one intent log entry). Returns whether it changed
    /// anything, the revision after, and the leases it granted and revoked.
    pub(super) async fn finish(mut self) -> Result<(bool, i64, Vec<(i64, i64)>, Vec<i64>)> {
        if self.sub > 0 {
            self.meta.rev += 1;
        }
        if self.meta != self.start_meta {
            self.t.put(META, &enc(&self.meta)).await?;
        }
        let changed = !self.t.is_empty();
        self.t.apply_logged()?;
        Ok((
            changed,
            self.meta.rev,
            self.leases_added,
            self.leases_removed,
        ))
    }

    pub(super) fn check_key(&self, key: &[u8]) -> Result<()> {
        if key.is_empty() {
            return Err(EtcdError::EmptyKey);
        }
        // Its history entries are the longest tree keys it gets.
        let max = (self.max_key - 1 - 2 - 16) / 2;
        if h_prefix(key).len() + 16 > self.max_key {
            return Err(EtcdError::KeyTooLong(max));
        }
        Ok(())
    }

    pub(super) async fn record(
        &mut self,
        key: &[u8],
        prev: Option<(i64, i64)>,
        h: Hist,
    ) -> Result<()> {
        let (main, sub) = (self.meta.rev + 1, self.sub);
        self.t.put(&h_key(key, main, sub), &enc(&h)).await?;
        self.t
            .put(
                &r_key(main, sub),
                &enc(&Change {
                    key: key.to_vec(),
                    prev,
                }),
            )
            .await?;
        self.sub += 1;
        Ok(())
    }

    pub(super) async fn put(&mut self, r: &pb::PutRequest) -> Result<pb::PutResponse> {
        self.check_key(&r.key)?;
        let cur = get_current(&self.t, &r.key).await?;
        let prev_kv = match &cur {
            Some(c) => Some(current_kv(&self.t, &r.key, c).await?),
            None => None,
        };
        let value = if r.ignore_value {
            match &prev_kv {
                Some(p) => p.value.clone(),
                None => return Err(EtcdError::KeyNotFound),
            }
        } else {
            r.value.clone()
        };
        let lease = if r.ignore_lease {
            match &cur {
                Some(c) => c.lease,
                None => return Err(EtcdError::KeyNotFound),
            }
        } else {
            r.lease
        };
        if lease != 0 && self.t.get(&l_key(lease)).await?.is_none() {
            return Err(EtcdError::LeaseNotFound);
        }
        let main = self.meta.rev + 1;
        let sub = self.sub;
        let next = Current {
            create: cur.map_or(main, |c| c.create),
            main,
            sub,
            version: cur.map_or(1, |c| c.version + 1),
            lease,
        };
        self.record(
            &r.key,
            cur.map(|c| (c.main, c.sub)),
            Hist::Put {
                create: next.create,
                version: next.version,
                lease,
                value,
            },
        )
        .await?;
        self.t.put(&k_key(&r.key), &enc(&next)).await?;
        let old_lease = cur.map_or(0, |c| c.lease);
        if old_lease != lease {
            if old_lease != 0 {
                self.t.delete(&a_key(old_lease, &r.key)).await?;
            }
            if lease != 0 {
                self.t.put(&a_key(lease, &r.key), b"").await?;
            }
        }
        Ok(pb::PutResponse {
            header: None,
            prev_kv: if r.prev_kv { prev_kv } else { None },
        })
    }

    /// Delete live key `key` (its state `cur`).
    pub(super) async fn delete_key(&mut self, key: &[u8], cur: Current) -> Result<()> {
        self.record(key, Some((cur.main, cur.sub)), Hist::Tombstone)
            .await?;
        self.t.delete(&k_key(key)).await?;
        if cur.lease != 0 {
            self.t.delete(&a_key(cur.lease, key)).await?;
        }
        Ok(())
    }

    pub(super) async fn delete_range(
        &mut self,
        r: &pb::DeleteRangeRequest,
    ) -> Result<pb::DeleteRangeResponse> {
        let kr = KeyRange::new(&r.key, &r.range_end);
        let keys = found(&self.t, &kr, None).await?;
        let mut prev_kvs = Vec::new();
        let deleted = keys.len() as i64;
        for f in keys {
            let c = Current {
                create: f.create,
                main: f.main,
                sub: f.sub,
                version: f.version,
                lease: f.lease,
            };
            if r.prev_kv {
                prev_kvs.push(current_kv(&self.t, &f.key, &c).await?);
            }
            self.delete_key(&f.key, c).await?;
        }
        Ok(pb::DeleteRangeResponse {
            header: None,
            deleted,
            prev_kvs,
        })
    }

    pub(super) async fn txn(
        &mut self,
        r: &pb::TxnRequest,
        header: &Option<pb::ResponseHeader>,
    ) -> Result<pb::TxnResponse> {
        let ok = compares_hold(&self.t, &r.compare).await?;
        let ops = if ok { &r.success } else { &r.failure };
        let mut responses = Vec::new();
        for op in ops {
            let response = match &op.request {
                None => continue,
                Some(Request::RequestRange(q)) => {
                    let cur = self.cur_rev();
                    let mut x = range(&self.t, &self.meta, cur, q).await?;
                    x.header = *header;
                    Response::ResponseRange(x)
                }
                Some(Request::RequestPut(p)) => {
                    let mut x = self.put(p).await?;
                    x.header = *header;
                    Response::ResponsePut(x)
                }
                Some(Request::RequestDeleteRange(d)) => {
                    let mut x = self.delete_range(d).await?;
                    x.header = *header;
                    Response::ResponseDeleteRange(x)
                }
                Some(Request::RequestTxn(t)) => {
                    let mut x = Box::pin(self.txn(t, header)).await?;
                    x.header = *header;
                    Response::ResponseTxn(x)
                }
            };
            responses.push(pb::ResponseOp {
                response: Some(response),
            });
        }
        Ok(pb::TxnResponse {
            header: None,
            succeeded: ok,
            responses,
        })
    }

    pub(super) async fn lease_grant(&mut self, id: i64, ttl: i64) -> Result<i64> {
        let id = if id != 0 {
            if self.t.get(&l_key(id)).await?.is_some() {
                return Err(EtcdError::LeaseExists);
            }
            id
        } else {
            // Ids from a counter starting at a random-looking point (as
            // etcd's look), skipping any a client chose.
            if self.meta.next_lease <= 0 {
                let seed = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_nanos() as u64)
                    .unwrap_or(1);
                self.meta.next_lease = (blake3::hash(&seed.to_le_bytes()).as_bytes()[0..8]
                    .iter()
                    .fold(0u64, |a, b| (a << 8) | *b as u64)
                    >> 16) as i64
                    | 1;
            }
            loop {
                let id = self.meta.next_lease;
                self.meta.next_lease += 1;
                if self.t.get(&l_key(id)).await?.is_none() {
                    break id;
                }
            }
        };
        self.t.put(&l_key(id), &enc(&LeaseRec { ttl })).await?;
        self.leases_added.push((id, ttl));
        Ok(id)
    }

    pub(super) async fn lease_revoke(&mut self, id: i64) -> Result<()> {
        if self.t.get(&l_key(id)).await?.is_none() {
            return Err(EtcdError::LeaseNotFound);
        }
        let p = a_prefix(id);
        let end = crate::kv::prefix_end(&p).unwrap();
        for (k, _) in scan(&self.t, p.clone(), end).await? {
            let key = &k[p.len()..];
            if let Some(c) = get_current(&self.t, key).await?
                && c.lease == id
            {
                self.delete_key(key, c).await?;
            }
            self.t.delete(&k).await?;
        }
        self.t.delete(&l_key(id)).await?;
        self.leases_removed.push(id);
        Ok(())
    }

    /// Some of the compaction in progress. None: there's none; Some(Some(rev)):
    /// it's done (up to rev); Some(None): more to do.
    pub(super) async fn compact_batch(&mut self) -> Result<Option<Option<i64>>> {
        let Some((target, cursor)) = self.meta.compacting.clone() else {
            return Ok(None);
        };
        let mut deletes = 0;
        let mut cursor = cursor;
        if cursor.first() == Some(&b'H') {
            // Each key's history at or below the target: only its last
            // entry stays, and not even that if it's a tombstone.
            while deletes < COMPACT_BATCH {
                let next = self
                    .t
                    .range_raw(
                        Bound::Included(cursor.as_slice()),
                        Bound::Excluded(&b"I"[..]),
                        1,
                    )
                    .await?;
                let Some((hk, _)) = next.into_iter().next() else {
                    cursor = b"R".to_vec();
                    break;
                };
                let Some((key, _, _)) = parse_h(&hk) else {
                    // Not ours; step over it.
                    cursor = hk;
                    cursor.push(0);
                    continue;
                };
                let prefix = h_prefix(&key);
                let mut upto = prefix.clone();
                upto.extend(be(target + 1));
                let old = self
                    .t
                    .range_raw(
                        Bound::Included(prefix.as_slice()),
                        Bound::Excluded(upto.as_slice()),
                        usize::MAX,
                    )
                    .await?;
                if let Some(((lk, lv), rest)) = old.split_last() {
                    // A change at the target itself is an event a watch
                    // from the compacted revision still gets, with the one
                    // before it as `prev_kv` (a delete's is the object
                    // deleted, which kube-apiserver needs): that one stays
                    // too, and so does the change (a tombstone gone would
                    // bring the value before it back). The next compaction
                    // past it takes both (audit E2).
                    let at_target = parse_h(lk).is_some_and(|(_, main, _)| main == target);
                    let keep = if at_target { 1 } else { 0 };
                    for (k, _) in &rest[..rest.len() - keep.min(rest.len())] {
                        self.t.delete(k).await?;
                        deletes += 1;
                    }
                    let last: Hist = dec(&self.t.read_val(lv).await?, "history")?;
                    if last == Hist::Tombstone && !at_target {
                        let lk = lk.clone();
                        self.t.delete(&lk).await?;
                        deletes += 1;
                    }
                }
                cursor = crate::kv::prefix_end(&prefix).unwrap();
            }
        }
        if cursor.first() == Some(&b'R') {
            // Events below the target.
            let hi = r_key(target, 0);
            let old = self
                .t
                .range_raw(
                    Bound::Included(&b"R"[..]),
                    Bound::Excluded(hi.as_slice()),
                    COMPACT_BATCH.saturating_sub(deletes).max(1),
                )
                .await?;
            let n = old.len();
            for (k, _) in old {
                self.t.delete(&k).await?;
            }
            if n == 0 {
                self.meta.compacting = None;
                return Ok(Some(Some(target)));
            }
        }
        self.meta.compacting = Some((target, cursor));
        Ok(Some(None))
    }
}
