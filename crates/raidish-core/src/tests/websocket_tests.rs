//! Requests off the wire, as a read-only caller's.

use super::*;
use crate::fence::Stamp;
use crate::types::ep;
use std::time::Duration;

fn req(op: WsOp) -> Vec<u8> {
    let data = vec![0u8; BLOCK_SIZE];
    let payload = (op == WsOp::Write).then_some(&data[..]);
    encode_request(op, 2, 7, 1, 42, Stamp::Pool(ep(9)), Duration::ZERO, payload)
}

/// H-30: a read-only caller's writes and flushes are refused, and its
/// other requests carry no epoch, so they can't raise the fencing floor.
#[test]
fn h30_a_read_only_request_carries_no_epoch_and_no_writes() {
    for op in [WsOp::Write, WsOp::Flush] {
        let data = req(op);
        let r = WsRequest::parse(&data).unwrap();
        assert_eq!(r.epoch(), ep(9));
        assert!(
            matches!(r.read_only(), Err(WsStatus::Forbidden)),
            "{:?}",
            op
        );
    }
    let data = req(WsOp::Read);
    let r = WsRequest::parse(&data).unwrap().read_only().unwrap();
    assert_eq!(r.epoch(), ep(0));
    assert_eq!(r.stamp().map(|s| s.epoch()), Some(ep(0)));
    assert_eq!((r.id(), r.disk_index(), r.block_id()), (42, 2, 7));
    // Unparsed: the id, if it got that far.
    assert_eq!(request_id(&data[..23]), 42);
    assert_eq!(request_id(&data[..10]), 0);
}

/// H-9: a request's block count is the peer's: one too large to be a
/// payload's size (on a 32-bit build, too) has none, rather than wrapping.
#[test]
fn h9_a_huge_block_count_has_no_payload() {
    let data = vec![0u8; BLOCK_SIZE];
    let mut wire = encode_request(
        WsOp::Write,
        0,
        0,
        u32::MAX,
        1,
        Stamp::Pool(ep(1)),
        Duration::ZERO,
        Some(&data),
    );
    let r = WsRequest::parse(&wire).unwrap();
    assert_eq!(r.count(), u32::MAX);
    assert!(r.write_data().is_none());
    // One block's count does have it.
    wire[11..15].copy_from_slice(&1u32.to_le_bytes());
    assert_eq!(
        WsRequest::parse(&wire)
            .unwrap()
            .write_data()
            .map(<[u8]>::len),
        Some(BLOCK_SIZE)
    );
}
