// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Redundant ack asks: while the commit clamp binds, the leader asks lagging
//! holders for their ack index (`MsgAskAckIndex`). When an append covering the
//! cutoff is already in flight to a holder and its grant has caught up with
//! every ack it has sent, the holder's answer can't arrive before that append's
//! response, which raises the grant at least as far. The leader marks such an
//! ask (`reject`, read with `util::is_redundant_ack_ask`) so the application
//! can drop it; every other ask goes out unmarked, as before.

use harness::*;
use raft::eraftpb::*;
use raft::storage::MemStorage;
use raft::*;

use std::time::{Duration, Instant};

use super::test_lagging_holder::pump;
use crate::test_util::*;

/// Long enough that every scenario finishes inside one lease.
const LEASE_MICROS: u64 = 60_000_000;

/// The library's per-holder ask interval (`ACK_INDEX_ASK_INTERVAL_MICROS`).
const ASK_INTERVAL: Duration = Duration::from_millis(5);

/// Every follower asks for a lease.
fn ask_config(id: u64) -> Config {
    Config {
        check_quorum: true,
        read_only_option: ReadOnlyOption::GrantLeases,
        read_lease_duration_micros: LEASE_MICROS,
        max_num_read_leases: 30,
        ask_for_read_lease: id != 1,
        read_lease_catchup_margin: 10,
        ..new_test_config(id, 10, 1)
    }
}

/// An `n`-node group led by 1 in which every follower holds a grant.
fn group(n: u64) -> Network {
    let l = default_logger();
    let ids: Vec<u64> = (1..=n).collect();
    let peers = ids
        .iter()
        .map(|&id| {
            let storage = new_storage();
            storage.initialize_with_conf_state((ids.clone(), vec![]));
            Some(new_test_raft_with_config(&ask_config(id), storage, &l))
        })
        .collect();
    let mut nt = Network::new_with_config(peers, &ask_config(1), &l);
    // The lease-ask rate limiter counts from process start.
    std::thread::sleep(Duration::from_millis(15));
    nt.send(vec![new_message(1, 1, MessageType::MsgHup, 0)]);
    nt.send(vec![new_message(1, 1, MessageType::MsgBeat, 0)]);
    for id in 2..=n {
        assert!(
            nt.peers
                .get_mut(&1)
                .unwrap()
                .read_only
                .has_active_granted_lease(id),
            "setup: {} holds a grant",
            id
        );
    }
    nt
}

fn no_drop(_: &Message) -> bool {
    false
}

/// The leader steps `m`, persists, and returns what it sent.
fn leader_step(nt: &mut Network, m: Message) -> Vec<Message> {
    let p = nt.peers.get_mut(&1).unwrap();
    let _ = p.step(m);
    p.persist();
    p.read_messages()
}

/// Delivers one hop: each message not dropped is stepped at its target, which
/// persists; returns what the targets sent.
fn hop(nt: &mut Network, msgs: Vec<Message>, drop: &dyn Fn(&Message) -> bool) -> Vec<Message> {
    let mut out = vec![];
    for m in msgs {
        if drop(&m) {
            continue;
        }
        let p = nt.peers.get_mut(&m.to).unwrap();
        let _ = p.step(m);
        p.persist();
        out.extend(p.read_messages());
    }
    out
}

/// The ack asks in `msgs`, as (holder, marked) sorted by holder.
fn asks(msgs: &[Message]) -> Vec<(u64, bool)> {
    let mut a: Vec<_> = msgs
        .iter()
        .filter(|m| m.get_msg_type() == MessageType::MsgAskAckIndex)
        .map(|m| (m.to, util::is_redundant_ack_ask(m)))
        .collect();
    a.sort_unstable();
    a
}

fn propose(nt: &mut Network) -> Vec<Message> {
    leader_step(nt, new_message(1, 1, MessageType::MsgPropose, 1))
}

/// The followers' acks to `appends`, in follower order; `drop` selects lost
/// appends.
fn acks(nt: &mut Network, appends: Vec<Message>, drop: &dyn Fn(&Message) -> bool) -> Vec<Message> {
    let mut r: Vec<_> = hop(nt, appends, drop)
        .into_iter()
        .filter(|m| m.get_msg_type() == MessageType::MsgAppendResponse)
        .collect();
    r.sort_by_key(|m| m.from);
    r
}

fn take_ack(acks: &mut Vec<Message>, from: u64) -> Message {
    let i = acks.iter().position(|m| m.from == from).unwrap();
    acks.remove(i)
}

fn committed(nt: &Network) -> u64 {
    nt.peers[&1].raft_log.committed
}

fn last_index(nt: &Network) -> u64 {
    nt.peers[&1].raft_log.last_index()
}

/// The mark is `reject` on `MsgAskAckIndex` only.
#[test]
fn test_redundant_ack_ask_mark() {
    let mut m = Message::default();
    m.set_msg_type(MessageType::MsgAskAckIndex);
    assert!(!util::is_redundant_ack_ask(&m));
    m.reject = true;
    assert!(util::is_redundant_ack_ask(&m));
    m.set_msg_type(MessageType::MsgAppendResponse);
    assert!(
        !util::is_redundant_ack_ask(&m),
        "reject on another type keeps its own meaning"
    );
}

/// Every follower holds a grant and every append is in flight: the holders
/// still behind when the quorum forms are asked, every ask is marked, and the
/// write commits on the last holder's own ack without any answer.
#[test]
fn test_ack_asks_marked_while_append_in_flight() {
    for n in [3u64, 5, 7] {
        let mut nt = group(n);
        let appends = propose(&mut nt);
        let w = last_index(&nt);
        let mut seen = vec![];
        for a in acks(&mut nt, appends, &no_drop) {
            seen.extend(asks(&hop(&mut nt, vec![a], &no_drop)));
        }
        let q = n / 2 + 1; // quorum size, leader included
        let behind: Vec<_> = (q + 1..=n).map(|id| (id, true)).collect();
        assert_eq!(seen, behind, "n={n}: the holders behind at the quorum-th ack, marked");
        assert_eq!(committed(&nt), w, "n={n}: the write commits on the acks alone");
    }
}

/// A holder in Probe gets an unmarked ask: no covering append is in flight.
#[test]
fn test_ack_ask_to_probe_holder_unmarked() {
    let mut nt = group(5);
    let _ = leader_step(&mut nt, new_message(5, 1, MessageType::MsgUnreachable, 0));
    let appends = propose(&mut nt);
    let mut acks = acks(&mut nt, appends, &|m| m.to == 5);
    let mut seen = vec![];
    for from in [2, 3] {
        let a = take_ack(&mut acks, from);
        seen.extend(asks(&hop(&mut nt, vec![a], &no_drop)));
    }
    assert_eq!(seen, vec![(4, true), (5, false)]);
}

/// A grant below the holder's `matched` (here a new incarnation's, set from its
/// commit index) gets an unmarked ask even with a covering append in flight:
/// that append's response raises the grant only to its own index.
#[test]
fn test_ack_ask_unmarked_when_grant_below_matched() {
    let l = default_logger();
    let mut nt = group(5);

    // w1 reaches every follower but 4, so the clamp holds it.
    let appends = propose(&mut nt);
    let w1 = last_index(&nt);
    let acks1 = acks(&mut nt, appends, &|m| m.to == 4);
    let _ = hop(&mut nt, acks1, &no_drop);
    assert!(committed(&nt) < w1, "4's lost append holds w1");

    // 5 restarts in the same term with its log; its promise is lost.
    let store: MemStorage = nt.peers[&5].raft_log.store.clone();
    store.wl().set_hardstate(nt.peers[&5].hard_state());
    nt.peers.insert(
        5,
        Interface::new(Raft::new(&ask_config(5), store, &l).unwrap()),
    );
    // A heartbeat round re-grants it from its commit index; 4 hears nothing.
    let beat = leader_step(&mut nt, new_message(1, 1, MessageType::MsgBeat, 0));
    pump(&mut nt, beat, &|m| m.to == 4 || m.from == 4);
    let n1 = &nt.peers[&1];
    let acked5 = n1.read_only.granted_lease(5).unwrap().acked_index;
    let matched5 = n1.prs().get(5).unwrap().matched;
    assert_eq!(matched5, w1);
    assert!(acked5 < matched5, "setup: 5's new grant is below its matched");

    // w2: 4's append is lost again. Past the ask interval, so the asks at the
    // w2 cutoff aren't held back by those at the w1 one.
    let appends = propose(&mut nt);
    let mut acks2 = acks(&mut nt, appends, &|m| m.to == 4);
    let _ = hop(&mut nt, vec![take_ack(&mut acks2, 2)], &no_drop); // cutoff w1
    std::thread::sleep(ASK_INTERVAL + Duration::from_millis(1));
    let at_w2 = asks(&hop(&mut nt, vec![take_ack(&mut acks2, 3)], &no_drop));
    assert_eq!(
        at_w2,
        vec![(4, true), (5, false)],
        "4's grant has caught up, so its ask is marked; 5's grant is below its matched"
    );
}

/// A dropped marked ask doesn't hold back the holder's next unmarked one: after
/// 4 drops to Probe, its ask goes out at once, inside the ask interval.
#[test]
fn test_unmarked_ask_not_held_back_by_marked_one() {
    let mut nt = group(5);
    let appends = propose(&mut nt);
    let mut acks = acks(&mut nt, appends, &no_drop);
    let t0 = Instant::now();
    let mut first = vec![];
    for from in [2, 3] {
        first.extend(asks(&hop(&mut nt, vec![take_ack(&mut acks, from)], &no_drop)));
    }
    assert_eq!(first, vec![(4, true), (5, true)]);

    let _ = leader_step(&mut nt, new_message(4, 1, MessageType::MsgUnreachable, 0));
    // 5's ack re-runs the clamp, which 4 still holds.
    let out = hop(&mut nt, vec![take_ack(&mut acks, 5)], &no_drop);
    if t0.elapsed() >= ASK_INTERVAL {
        eprintln!("inconclusive: the run took longer than the ask interval");
        return;
    }
    assert_eq!(asks(&out), vec![(4, false)]);
}

/// A lost ack with every marked ask dropped: the next heartbeat round makes the
/// leader resend from the holder's next index, and that append's response lifts
/// the clamp. No ask is delivered at all.
#[test]
fn test_lost_ack_recovers_by_heartbeat() {
    let mut nt = group(5);
    let appends = propose(&mut nt);
    let w = last_index(&nt);
    let acks = acks(&mut nt, appends, &no_drop);
    let out = hop(&mut nt, acks, &|m| m.from == 5);
    let sent = asks(&out);
    assert!(sent.contains(&(5, true)), "5 was asked, marked: {:?}", sent);
    assert!(sent.iter().all(|&(_, marked)| marked));
    assert!(committed(&nt) < w, "5's lost ack holds the clamp");

    let is_ask = |m: &Message| m.get_msg_type() == MessageType::MsgAskAckIndex;
    let beat = leader_step(&mut nt, new_message(1, 1, MessageType::MsgBeat, 0));
    pump(&mut nt, beat, &is_ask);
    assert_eq!(committed(&nt), w, "one heartbeat round lifts the clamp");
}

/// A marked ask that reaches a holder anyway is answered as usual.
#[test]
fn test_holder_answers_marked_ask() {
    let mut nt = group(3);
    let mut ask = new_message(1, 2, MessageType::MsgAskAckIndex, 0);
    ask.term = nt.peers[&1].term;
    ask.reject = true;
    let out = hop(&mut nt, vec![ask], &no_drop);
    let resp = out
        .iter()
        .find(|m| m.get_msg_type() == MessageType::MsgAskAckIndexResp && m.to == 1)
        .expect("the holder answers");
    assert_eq!(resp.index, nt.peers[&2].raft_log.last_index());
}
