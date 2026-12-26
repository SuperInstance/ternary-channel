# Changelog

## 0.2.0

Behaviour changes, so the minor version moves.

- `BroadcastChannel` gives every subscriber a copy. It was one shared queue. New: `receive_for`. A message sent with no subscribers is dropped.
- `ReliableChannel::send` delivers: `receive` returned `None` for ever.
- `ReliableChannel::retry_pending` queues the message again, not just a counter.
- Acknowledged and failed messages no longer count against capacity.
- `ReliableChannel::send` refuses an ID that is still pending.
- `ReliableChannel::pending_count` is the number waiting to be received.
- `ChannelMux::receive_any` takes turns; it always served the first channel.
- README rewritten to match the code.
