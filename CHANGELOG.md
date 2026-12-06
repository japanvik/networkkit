# Changelog

## 0.2.0 (unreleased)

### Added
- Pull-based federation: buses link over HTTP; non-local targets are buffered in an outbox that peers poll
  (`GET /federation/outbox`). Relayed messages are tagged `federated:<name>`, never re-pushed, and still
  buffered for a third bus, so leaf buses behind one hub reach each other.
- `federation_local_agents`: agents a bus hosts stay local even while their HELO has lapsed.
- Dynamic routing table and the bus-to-bus router (`python -m networkkit.router`), with a mailbox-directory
  delivery mode for harnesses.
- Message correlation: `id` on every message and optional `in_reply_to`.
- `netkit peers`; `GET /peers`.
- Scheduler records `last_run` and `run_count`.

### Changed
- **The databus binds to 127.0.0.1 by default** (was 0.0.0.0), and the ZeroMQ publisher follows the HTTP
  host (was always `tcp://*`). Set `host` explicitly, ideally with `auth_token`, to expose a bus.
- Scheduler intervals use wall-clock time against the persisted `last_run`, so they count time asleep and
  do not all fire on restart; a 150 s startup grace lets subscribers reconnect first.
- `netkit send` defaults to `CHAT` (was `INFO`), converts literal `\n` to newlines, and wraps plain text in a
  JSON `{"text": ...}` envelope.

### Fixed
- ZeroMQ publish uses `NOBLOCK` inside the async loop.
- The `federated:` prefix is stripped before ZeroMQ publish.
- Runtime `schedules.json` is no longer tracked.
