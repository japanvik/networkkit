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

# Check status
netkit status

# Send a message
netkit send "hello" --to agent1 --type CHAT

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

Messages relayed from another bus arrive with source `federated:<name>`; they are never pushed back
(loop prevention), but they are buffered for pull when the target lives on a third bus, so two leaf
buses behind one hub can talk to each other.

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
  "id": "11720550",
  "in_reply_to": null
}
```

`id` is assigned when missing; set `in_reply_to` to the `id` you are answering. `netkit send` defaults to
`CHAT`, turns a literal `\n` into a newline, and wraps plain text as `{"text": "..."}`.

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

## License

Apache-2.0
