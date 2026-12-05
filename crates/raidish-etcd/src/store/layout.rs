//! The keyspace's layout: the records kept and the keys they're kept under.

use super::*;

pub(super) const META: &[u8] = b"M";

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub(super) struct Meta {
    /// The current revision.
    pub(super) rev: i64,
    /// Revisions below this one are gone.
    pub(super) compact: i64,
    /// A compaction in progress: its revision and how far it got (the
    /// next tree key to look at).
    pub(super) compacting: Option<(i64, Vec<u8>)>,
    /// The next lease id to try.
    pub(super) next_lease: i64,
}

impl Default for Meta {
    fn default() -> Self {
        Meta {
            rev: FIRST_REV,
            compact: 0,
            compacting: None,
            next_lease: 0,
        }
    }
}

/// A live key (`K`): where its current value is in its history.
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Current {
    pub(super) create: i64,
    /// Its revision: the history entry holding its value.
    pub(super) main: i64,
    pub(super) sub: i64,
    pub(super) version: i64,
    pub(super) lease: i64,
}

/// A history entry (`H`).
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub(super) enum Hist {
    Put {
        create: i64,
        version: i64,
        lease: i64,
        value: Vec<u8>,
    },
    Tombstone,
}

/// An event (`R`): the key that changed, and its previous revision.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub(super) struct Change {
    pub(super) key: Vec<u8>,
    pub(super) prev: Option<(i64, i64)>,
}

/// A lease (`L`).
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct LeaseRec {
    pub(super) ttl: i64,
}

pub(super) fn dec<T: for<'a> Deserialize<'a>>(b: &[u8], what: &str) -> Result<T> {
    Ok(crate::service_tree::dec_bin(b, &format!("etcd {}", what))?)
}

pub(super) fn be(v: i64) -> [u8; 8] {
    (v as u64).to_be_bytes()
}

pub(super) fn rd_be(b: &[u8]) -> i64 {
    u64::from_be_bytes(b[..8].try_into().unwrap()) as i64
}

pub(super) fn k_key(key: &[u8]) -> Vec<u8> {
    let mut k = Vec::with_capacity(key.len() + 1);
    k.push(b'K');
    k.extend_from_slice(key);
    k
}

/// `key`, escaped: ordered as the keys are and prefix-free once
/// terminated (0x00 → 0x00 0xff; the terminator is 0x00 0x01).
pub(super) fn esc(key: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(key.len() + 4);
    for &b in key {
        out.push(b);
        if b == 0 {
            out.push(0xff);
        }
    }
    out
}

/// A key's history: every `H` entry of it starts with this.
pub(super) fn h_prefix(key: &[u8]) -> Vec<u8> {
    let mut k = vec![b'H'];
    k.extend(esc(key));
    k.extend([0, 1]);
    k
}

pub(super) fn h_key(key: &[u8], main: i64, sub: i64) -> Vec<u8> {
    let mut k = h_prefix(key);
    k.extend(be(main));
    k.extend(be(sub));
    k
}

/// The (key, main, sub) of an `H` entry's tree key.
pub(super) fn parse_h(k: &[u8]) -> Option<(Vec<u8>, i64, i64)> {
    if k.len() < 1 + 2 + 16 || k[0] != b'H' {
        return None;
    }
    let (body, revs) = k[1..].split_at(k.len() - 1 - 16);
    let body = body.strip_suffix(&[0, 1])?;
    let mut key = Vec::with_capacity(body.len());
    let mut i = 0;
    while i < body.len() {
        key.push(body[i]);
        if body[i] == 0 {
            if body.get(i + 1) != Some(&0xff) {
                return None;
            }
            i += 1;
        }
        i += 1;
    }
    Some((key, rd_be(&revs[..8]), rd_be(&revs[8..])))
}

pub(super) fn r_key(main: i64, sub: i64) -> Vec<u8> {
    let mut k = vec![b'R'];
    k.extend(be(main));
    k.extend(be(sub));
    k
}

pub(super) fn l_key(id: i64) -> Vec<u8> {
    let mut k = vec![b'L'];
    k.extend(be(id));
    k
}

pub(super) fn a_prefix(id: i64) -> Vec<u8> {
    let mut k = vec![b'A'];
    k.extend(be(id));
    k
}

pub(super) fn a_key(id: i64, key: &[u8]) -> Vec<u8> {
    let mut k = a_prefix(id);
    k.extend_from_slice(key);
    k
}

/// A range of keys as etcd asks for it: `range_end` empty is `key` alone,
/// "\0" every key from `key` on, otherwise `[key, range_end)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyRange {
    pub start: Vec<u8>,
    /// None: `start` alone. Some(None): unbounded.
    pub end: Option<Option<Vec<u8>>>,
}

impl KeyRange {
    pub fn new(key: &[u8], range_end: &[u8]) -> Self {
        let end = match range_end {
            [] => None,
            [0] => Some(None),
            e => Some(Some(e.to_vec())),
        };
        KeyRange {
            start: key.to_vec(),
            end,
        }
    }

    pub fn contains(&self, k: &[u8]) -> bool {
        match &self.end {
            None => k == self.start.as_slice(),
            Some(None) => k >= self.start.as_slice(),
            Some(Some(e)) => k >= self.start.as_slice() && k < e.as_slice(),
        }
    }

    /// Whether it is a range at all (not one key).
    pub(super) fn is_range(&self) -> bool {
        self.end.is_some()
    }

    /// The tree keys of its live keys.
    pub(super) fn current_bounds(&self) -> (Vec<u8>, Vec<u8>) {
        let hi = match &self.end {
            Some(Some(e)) => k_key(e),
            _ => b"L".to_vec(),
        };
        (k_key(&self.start), hi)
    }

    /// The tree keys of its history.
    pub(super) fn history_bounds(&self) -> (Vec<u8>, Vec<u8>) {
        let mut lo = vec![b'H'];
        lo.extend(esc(&self.start));
        let hi = match &self.end {
            Some(Some(e)) => {
                let mut h = vec![b'H'];
                h.extend(esc(e));
                h
            }
            _ => b"I".to_vec(),
        };
        (lo, hi)
    }
}

/// Where the store's writes are: every one applied, and every one durable.
/// A write is a change to the tree (one tree transaction); `rev` is the
/// keyspace's revision once it was applied.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct Mark {
    pub(super) writes: u64,
    pub(super) rev: i64,
}
