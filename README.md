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

## Worked example (measured)

`cargo run --example worked_example` prints:

```text
priority receive order=[3, 4, 2, 1]
first receive id=Some(10)
retry_pending requeued=1
duplicate receive id=Some(10)
after ack retry_pending=0
```

Messages 1–4 were sent Negative, Neutral, Positive, Positive; they
arrive Positive-first, FIFO within the priority (`3` before `4`).
The reliable half shows at-least-once delivery in four lines: the
message is received, not acked, re-queued by `retry_pending()`, and
received a second time. Deduplication by `Message::id` is the
receiver's job.

## Theory notes

These are bounded queues, and the bound is the point: `send` returns
`Err` at capacity instead of growing without limit or blocking, so
backpressure is explicit and the caller decides whether to drop,
retry, or shed load. `PriorityChannel` is three FIFO queues drained
in priority order — strict priority, so starvation of Negative
traffic under sustained Positive load is possible by construction;
if that matters, add aging above this crate. `ReliableChannel`
implements at-least-once delivery with caller-driven retry: there is
no timer, so "overdue" means whatever the caller's loop says it
means, and duplicates are expected, not exceptional. Exactly-once is
not on offer — as in distributed systems generally, it is assembled
from at-least-once plus idempotent receivers.

## Limitations

- **In-process only.** No sockets, threads, async, timers, or wire
  format; `receive` never blocks and returns `None` when empty.
  Polling or wrapping in your own event loop is on you.
- **Errors are `&'static str`.** Fine for logs, poor for programmatic
  handling; match on the string or pre-check capacity/state.
- **Starvation** of low priorities under sustained high-priority load
  (strict priority, no aging).
- **Broadcast is all-or-nothing:** one full subscriber queue fails the
  send for everyone, and a send with no subscribers drops the message.
  Each subscriber gets a full clone of the message.
- **Reliable lookups are O(n)** (`ack`, `status` walk the outbox),
  finished records accumulate until `clean_outbox()`, and duplicate
  delivery is normal (see worked example).
- `ChannelMux` name lookup is a linear search; fine for a handful of
  rooms, not for thousands of channels.
- Priority is only honoured by `PriorityChannel`; the other channels
  carry the field and ignore it.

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

Ternary Channel is the in-process messaging layer for the
SuperInstance ternary family: bounded queues whose priority field is
the family's `{-1, 0, +1}` value. It depends on no other crate and
defines no wire format. Siblings:
[`ternary-types`](https://crates.io/crates/ternary-types) (the shared
trit type), [`ternary-consensus`](https://crates.io/crates/ternary-consensus)
(three-valued voting simulation),
[`ternary-semaphore`](https://crates.io/crates/ternary-semaphore)
(ternary resource permits).

## References

1. Hoare, C. A. R. (1978). "Communicating Sequential Processes." *Communications of the ACM*, 21(8), 666–677.
2. Tanenbaum, A. S. & Van Steen, M. (2017). *Distributed Systems*, 3rd ed. Pearson.
3. Saltzer, J. H., Reed, D. P., Clark, D. D. (1984). "End-to-End
   Arguments in System Design." *ACM Transactions on Computer
   Systems* 2(4), 277-288. - Why reliability and deduplication belong
   at the endpoints, as they do here.

## License

MIT
