# NetworkKit

A lightweight communication framework for distributed agents. Pub/sub messaging (ZeroMQ), HTTP ingress (FastAPI), built-in scheduling, and a single CLI to manage it all.

NetworkKit is the connective tissue for multi-agent systems. Agents don't need to know about each other — they just publish and subscribe to a shared bus. Chat bots, automation workflows, AI agents, hardware sensors — they all speak the same protocol. No broker setup, no YAML sprawl, no infrastructure overhead. One `netkit start` and you have a running message bus with scheduled tasks that everything can talk to.

## Features

- **Message bus**: ZeroMQ pub/sub + HTTP POST ingress
- **Federation**: pull-based bus-to-bus links over HTTP (no inbound ports needed on the leaf side)
- **Correlation**: every message has an `id`; replies can carry `in_reply_to`
- **Scheduler**: interval and cron-based message scheduling (UTC), wall-clock intervals that survive sleep and restarts
- **Auth**: optional token-based access control
- **Config**: TOML config file with env var overrides
- **CLI**: `netkit` for daemon, peers, send and schedule management
- **Safe defaults**: binds to loopback unless you configure a host
- **Persistence**: schedules survive restarts

## Install

```bash
pip install networkkit
```

## Quick Start

```bash
# Start the databus
netkit start

# Agents seen on the bus (by HELO/ACK)
netkit peers

# Check status
netkit status

# Send a message (body on stdin keeps $, backticks and quotes intact)
netkit send --to agent1 <<'END'
hello
END
netkit send --to agent1 -f message.txt --reply-to 1a2b3c4d
netkit send "hello" --to agent1          # short argv body still works

# Add a scheduled message (every 5 minutes)
netkit schedule add --name heartbeat --to agent1 --type CHAT --interval 5m --content "ping"

# Add a cron job (daily at 09:00 UTC)
netkit schedule add --name daily-check --to agent1 --type CHAT --cron "0 9 * * *" --content "daily review"

# List schedules
netkit schedule list

# Trigger a schedule now
netkit schedule run heartbeat

# Remove a schedule
netkit schedule remove heartbeat

# View logs
netkit log -n 50

# Stop
netkit stop
```

## Configuration

Config file is searched in order:
1. `$NETWORKKIT_CONFIG` env var
2. `./networkkit.toml`
3. `~/.config/networkkit/networkkit.toml`

```toml
[server]
host = "127.0.0.1"   # default: loopback only. Expose it only together with auth_token.
port = 8000
zmq_port = 5555
# auth_token = "your-secret-token"
data_dir = "~/.local/share/networkkit"
log_level = "INFO"
```

The ZeroMQ publisher binds to the same host as the HTTP server, so a loopback bus does not expose pub/sub either.

All settings can be overridden with env vars: `NETWORKKIT_HOST`, `NETWORKKIT_PORT`, `NETWORKKIT_ZMQ_PORT`, `NETWORKKIT_AUTH_TOKEN`, `NETWORKKIT_DATA_DIR`, `NETWORKKIT_LOG_LEVEL`.

## Federation

Buses can be linked so agents on different machines reach each other. Federation is pull-based: a bus
buffers messages whose target is not local in an outbox, and peer buses poll `GET /federation/outbox`
over HTTP, so only the hub needs to be reachable.

```toml
[server]
federation_peers = ["http://hub.example:8000"]   # buses to pull from / push to
federation_local_agents = ["agent1"]              # agents this bus hosts, even while their HELO has lapsed
```

Between buses a relayed message is marked `federated:<name>`: it is never pushed back (loop prevention),
but it is buffered for pull when the target lives on a third bus, so two leaf buses behind one hub can talk
to each other. Local subscribers see the plain source name; the prefix is stripped before ZeroMQ publish.

### Router (two buses over ZeroMQ)

For two buses that can reach each other's ZeroMQ ports, the router subscribes to both and forwards each
message to the bus where its target lives, using each bus's routing table (agents seen by HELO/ACK):

```bash
python -m networkkit.router --local tcp://127.0.0.1:5555 --local-http http://127.0.0.1:8000 \
                            --remote tcp://127.0.0.1:5556 --remote-http http://127.0.0.1:8001
```

`--local-agents` / `--remote-agents` are fallbacks for when a routing table cannot be read. Across machines,
pull federation (above) is simpler: only the hub has to be reachable.

## Message Types

| Type | Description |
|------|-------------|
| `CHAT` | Conversational message |
| `SYSTEM` | System/infrastructure message |
| `INFO` | Non-conversational notification |
| `SENSOR` | Sensor data |
| `HELO` | Availability check |
| `ACK` | Availability response |
| `ERROR` | Error notification |

## API Endpoints

All endpoints accept an optional `X-NetworkKit-Token` header when auth is enabled.

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/data` | Publish a message to the bus |
| `GET` | `/schedules` | List all schedules |
| `POST` | `/schedules` | Create/update a schedule |
| `DELETE` | `/schedules/{name}` | Remove a schedule |
| `POST` | `/schedules/{name}/run` | Trigger a schedule immediately |
| `GET` | `/peers` | Agents seen recently (by HELO/ACK, with a TTL) |
| `GET` | `/federation/outbox?for=a,b` | Messages buffered for agents on other buses |

### Message format

```json
{
  "source": "agent1",
  "to": "agent2",
  "content": "hello",
  "message_type": "CHAT",
  "id": "3f2a9c1e",
  "in_reply_to": null
}
```

`id` is assigned when missing (8 hex characters); set `in_reply_to` to the `id` you are answering. `netkit send` defaults to
`CHAT` and wraps plain text as `{"text": "..."}`. `--to` is required, and the sender comes from `--source` or
`AGENT_NAME` (it refuses to guess). The body is read from stdin (`-` or no argument) or `-f FILE` byte for byte;
only an argv body has a literal `\n` turned into a newline. Exit codes: 0 sent, 2 usage error (nothing sent),
1 the bus could not be reached or did not report success. From Python, `networkkit.client.send()` does the same
and raises `SendError`.

### Schedule format

```json
{
  "name": "heartbeat",
  "to": "agent1",
  "message_type": "CHAT",
  "content": "ping",
  "interval": "5m",
  "enabled": true
}
```

Interval supports: `30s`, `5m`, `1h`, `1d` or raw seconds. Cron uses standard 5-field UTC expressions (minute hour day month weekday, 0=Sunday).

`netkit schedule list` also shows `last_run` (UTC, set after the message went out) and `run_count`, so you can
see whether a schedule actually fired. Intervals are measured in wall-clock time against the saved `last_run`:
time asleep counts, an overdue schedule fires once on wake, and nothing interval-based fires during the first
150 s after start (so subscribers can reconnect first).

## Python API

```python
from networkkit.messages import Message, MessageType
from networkkit.network import HTTPMessageSender, ZMQMessageReceiver

# Send a message
sender = HTTPMessageSender(publish_address="http://127.0.0.1:8000")
await sender.send_message(Message(
    source="agent1", to="agent2",
    content="hello", message_type=MessageType.CHAT,
))

# Subscribe to messages
class MySubscriber:
    name = "agent2"
    def is_intended_for_me(self, message): return message.to in (self.name, "ALL")
    async def handle_message(self, message): print(message.content)

receiver = ZMQMessageReceiver(subscribe_address="tcp://127.0.0.1:5555")
receiver.register_subscriber(MySubscriber())
await receiver.start()
```

## Runtime Files

- Config: `~/.config/networkkit/networkkit.toml`
- Schedules: `~/.local/share/networkkit/schedules.json`
- PID: `~/.local/share/networkkit/databus.pid`
- Log: `~/.local/share/networkkit/databus.log`

## Upgrading from 0.1

- The bus now binds to `127.0.0.1` by default (was `0.0.0.0`), and ZeroMQ follows the HTTP host. If other
  machines connect to your bus directly, set `host` in `networkkit.toml` (ideally with `auth_token`), or link
  the buses with federation instead.
- `netkit send` now defaults to `CHAT` (was `INFO`).

## License

Apache-2.0
