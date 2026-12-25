# Ternary Channel

**Ternary Channel** provides communication abstractions for inter-room messaging — direct channels, broadcast, priority-ordered delivery, reliable transport with acknowledgment and retry, and multiplexing many logical channels over one connection.

## Why It Matters

Reliable communication between distributed rooms requires more than TCP: messages need priorities (urgent vs. normal), multiplexing (multiple logical streams over one connection), and retry until acknowledged. Ternary Channel provides these with ternary priority levels {-1 (low), 0 (normal), +1 (high)}, enabling precedence-based message ordering that integrates with the ternary ecosystem.

## How It Works

### Channel Trait

```text
trait Channel {
    fn send(&mut self, msg: Message) -> Result<(), &'static str>;
    fn receive(&mut self) -> Option<Message>;   // never blocks
    fn close(&mut self);                        // no more sends; receive still drains
    fn is_open(&self) -> bool;
    fn pending_count(&self) -> usize;
}
```

Everything lives in one process. There are no sockets, threads or timers.

### Message Priority

`TernaryPriority` is `Negative` (-1, low), `Neutral` (0, normal) or `Positive` (+1, high). `PriorityChannel` hands out Positive before Neutral before Negative, and FIFO within a priority. A steady stream of Positive messages starves the rest. The other channels ignore priority.

### Direct Channel

A bounded FIFO queue. `send` fails when it is full.

### Broadcast Channel

Each subscriber has its own queue and gets a copy of each message sent while it is subscribed. Read with `receive_for(name)`; plain `receive` takes the next unread copy of the first subscriber that has one. If one subscriber's queue is full, `send` fails for all. A message sent with no subscribers is dropped.

A send copies the message once per subscriber.

### Reliable Channel

`send` queues the message and remembers it until `ack(id)`. There is no clock: you call `retry_pending()` when you think a reply is overdue. Each call queues unacknowledged messages again (unless the last copy is still unread). After `max_retries` calls, the next one marks the message `Failed`. So a receiver can see a message more than once.

`capacity` bounds the unread queue and the number of unacknowledged messages. Finished records stay until `clean_outbox()`. Lookups by ID walk the list, so they are O(n).

### Multiplexer

`ChannelMux` holds named direct channels. `send_on` and `receive_from` find one by name (a linear search). `receive_any` takes turns between them.

## Quick Start

```rust
use ternary_channel::{Channel, DirectChannel, Message, TernaryPriority};

let mut ch = DirectChannel::new("rooms", 256);
let msg = Message::new(1, "room-a", "room-b", vec![0x42], TernaryPriority::Positive);
ch.send(msg).unwrap();

let got = ch.receive().unwrap();
println!("Priority: {:?}, payload: {:?}", got.priority, got.payload);
```

## API

| Type | Description |
|------|-------------|
| `Channel` | Core trait: `send`, `receive`, `close`, `is_open`, `pending_count` |
| `DirectChannel` | Point-to-point bounded queue |
| `BroadcastChannel` | A copy for every subscriber |
| `PriorityChannel` | Three queues, highest priority first |
| `ReliableChannel` | Acknowledgment and retry |
| `ChannelMux` | Named channels behind one handle |
| `Message` | id, sender, recipient, payload, priority |
| `ChannelState` / `DeliveryStatus` | Open or closed; pending, acknowledged or failed |
| `TernaryPriority` | Negative (-1), Neutral (0), Positive (+1) |

## Architecture Notes

Ternary Channel provides the communication primitives for inter-room messaging in SuperInstance. In γ + η = C, Positive (+1) priority messages drive γ (growth — urgent coordination for expansion) and Negative (-1) priority messages carry η (avoidance — background failure reports and cleanup). It depends on no other crate and defines no wire format.

See [ARCHITECTURE.md](https://github.com/SuperInstance/SuperInstance/blob/main/ARCHITECTURE.md) for communication architecture.

## References

1. Hoare, C. A. R. (1978). "Communicating Sequential Processes." *Communications of the ACM*, 21(8), 666–677.
2. Tanenbaum, A. S. & Van Steen, M. (2017). *Distributed Systems*, 3rd ed. Pearson.
3. Tokio Documentation (2024). "Asynchronous Channels in Rust."

## License

MIT
