use ternary_channel::{Channel, Message, PriorityChannel, ReliableChannel, TernaryPriority};

fn msg(id: u64, p: TernaryPriority) -> Message {
    Message::new(id, "room-a", "room-b", vec![id as u8], p)
}

fn main() {
    // Priority order, FIFO within a priority.
    let mut ch = PriorityChannel::new("rooms", 16);
    for (id, p) in [
        (1, TernaryPriority::Negative),
        (2, TernaryPriority::Neutral),
        (3, TernaryPriority::Positive),
        (4, TernaryPriority::Positive),
    ] {
        ch.send(msg(id, p)).expect("capacity");
    }
    let order: Vec<u64> = (0..4).filter_map(|_| ch.receive()).map(|m| m.id).collect();
    println!("priority receive order={order:?}");
    assert_eq!(order, vec![3, 4, 2, 1]);

    // Reliable channel: no clock. retry_pending() re-queues unacked
    // messages, so the receiver can see duplicates (at-least-once).
    let mut rc = ReliableChannel::new("rooms", 16, 2);
    rc.send(msg(10, TernaryPriority::Neutral))
        .expect("capacity");
    println!("first receive id={:?}", rc.receive().map(|m| m.id));
    println!("retry_pending requeued={}", rc.retry_pending());
    println!("duplicate receive id={:?}", rc.receive().map(|m| m.id));
    rc.ack(10).expect("known id");
    println!("after ack retry_pending={}", rc.retry_pending());
}
