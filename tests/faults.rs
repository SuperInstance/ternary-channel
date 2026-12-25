use ternary_channel::*;

fn msg(id: u64) -> Message {
    Message::new(id, "a", "b", vec![1], TernaryPriority::Neutral)
}

#[test]
fn every_subscriber_gets_a_copy() {
    let mut ch = BroadcastChannel::new("bc", 4);
    ch.subscribe("x").unwrap();
    ch.subscribe("y").unwrap();
    ch.send(msg(1)).unwrap();
    assert_eq!(ch.pending_count(), 2);
    assert_eq!(ch.receive().unwrap().id, 1);
    assert_eq!(ch.receive().unwrap().id, 1);
    assert!(ch.receive().is_none());
}

#[test]
fn reliable_send_delivers() {
    let mut ch = ReliableChannel::new("r", 4, 3);
    ch.send(msg(1)).unwrap();
    assert_eq!(ch.receive().unwrap().id, 1);
    assert_eq!(ch.status(1), Some(DeliveryStatus::Pending));
}

#[test]
fn acked_messages_free_capacity() {
    let mut ch = ReliableChannel::new("r", 1, 3);
    for id in 0..10 {
        ch.send(msg(id)).unwrap();
        assert!(ch.send(msg(100)).is_err());
        ch.receive().unwrap();
        ch.ack(id).unwrap();
    }
}

#[test]
fn retry_delivers_again_without_piling_up() {
    let mut ch = ReliableChannel::new("r", 4, 2);
    ch.send(msg(1)).unwrap();
    assert_eq!(ch.retry_pending(), 1); // still unread: no second copy
    assert_eq!(ch.pending_count(), 1);
    assert_eq!(ch.receive().unwrap().id, 1); // read, but the ack is lost
    assert_eq!(ch.retry_pending(), 1);
    assert_eq!(ch.receive().unwrap().id, 1);
    assert!(ch.receive().is_none());
}

#[test]
fn a_pending_id_cannot_be_sent_twice() {
    let mut ch = ReliableChannel::new("r", 4, 2);
    ch.send(msg(1)).unwrap();
    assert!(ch.send(msg(1)).is_err());
    ch.ack(1).unwrap();
    ch.send(msg(1)).unwrap();
    assert_eq!(ch.status(1), Some(DeliveryStatus::Pending));
}

#[test]
fn receive_any_takes_turns() {
    let mut mux = ChannelMux::new();
    for name in ["a", "b", "c"] {
        mux.add_channel(name, 8).unwrap();
        for id in 0..3 {
            mux.send_on(name, msg(id)).unwrap();
        }
    }
    let order: String = std::iter::from_fn(|| mux.receive_any())
        .map(|(n, _)| n)
        .collect();
    assert_eq!(order, "abcabcabc");
}

fn rng(x: &mut u64) -> u64 {
    *x = x.wrapping_mul(6364136223846793005).wrapping_add(1);
    *x >> 33
}

#[test]
fn priority_channel_matches_a_stable_sort() {
    use TernaryPriority::*;
    let mut x = 3;
    for _ in 0..2000 {
        let cap = (rng(&mut x) % 6) as usize;
        let mut ch = PriorityChannel::new("p", cap);
        let mut model: Vec<(TernaryPriority, u64)> = Vec::new();
        for id in 0..30 {
            if rng(&mut x) % 3 < 1 {
                let best = model.iter().map(|m| m.0).max();
                let want =
                    best.map(|b| model.remove(model.iter().position(|m| m.0 == b).unwrap()).1);
                assert_eq!(ch.receive().map(|m| m.id), want);
            } else {
                let p = [Negative, Neutral, Positive][(rng(&mut x) % 3) as usize];
                let ok = ch.send(Message::new(id, "a", "b", vec![], p)).is_ok();
                assert_eq!(ok, model.len() < cap);
                if ok {
                    model.push((p, id));
                }
            }
            assert_eq!(ch.pending_count(), model.len());
        }
    }
}

/// Random sends, reads, acks and retries: the queues never pass their bound,
/// and nothing acknowledged is delivered afterwards.
#[test]
fn reliable_channel_stays_bounded() {
    let mut x = 11;
    for _ in 0..2000 {
        let cap = (rng(&mut x) % 4) as usize;
        let mut ch = ReliableChannel::new("r", cap, 2);
        let mut sent = 0;
        let mut acked = Vec::new();
        for _ in 0..40 {
            match rng(&mut x) % 4 {
                0 => sent += u64::from(ch.send(msg(sent)).is_ok()),
                1 => {
                    if let Some(m) = ch.receive() {
                        assert!(!acked.contains(&m.id));
                    }
                }
                2 if sent > 0 => {
                    let id = rng(&mut x) % sent;
                    ch.ack(id).unwrap();
                    acked.push(id);
                }
                _ => {
                    ch.retry_pending();
                }
            }
            assert!(ch.pending_count() <= cap);
            assert!(ch.count_with_status(DeliveryStatus::Pending) <= cap);
        }
    }
}
