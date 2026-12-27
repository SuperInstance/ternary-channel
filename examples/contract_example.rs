// Compile-verified copy of the CONTRACT.md example.
fn main() {
    use ternary_channel::{Channel, DirectChannel, Message, TernaryPriority};
    let mut ch = DirectChannel::new("rooms", 256);
    ch.send(Message::new(1, "room-a", "room-b", vec![0x42], TernaryPriority::Positive)).unwrap();
    assert_eq!(ch.receive().unwrap().payload, vec![0x42]);
}
