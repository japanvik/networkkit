"""NetworkKit Databus — message bus with scheduled publishing.

Run: python -m networkkit.databus
Config: networkkit.toml (optional, searched in CWD then ~/.config/networkkit/)
"""
import asyncio
import datetime
import json
import logging
import os
import time
import tomllib
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import uvicorn
import zmq
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ValidationError

from networkkit.messages import Message, MessageType

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

# ── Routing Table ──────────────────────────────────────────────────

PEER_TTL_SECONDS = 90  # peers expire after this many seconds without HELO/ACK


class PeerEntry:
    __slots__ = ("name", "description", "last_seen", "bus_origin")

    def __init__(self, name: str, description: str = "", bus_origin: str = "local"):
        self.name = name
        self.description = description
        self.last_seen = time.time()
        self.bus_origin = bus_origin

    def refresh(self, description: str = "", bus_origin: str | None = None):
        self.last_seen = time.time()
        if description:
            self.description = description
        if bus_origin is not None:
            self.bus_origin = bus_origin

    def is_alive(self) -> bool:
        return (time.time() - self.last_seen) < PEER_TTL_SECONDS

    def to_dict(self) -> dict:
        return {
            "name": self.name,
            "description": self.description,
            "last_seen": self.last_seen,
            "age_seconds": round(time.time() - self.last_seen, 1),
            "bus_origin": self.bus_origin,
            "alive": self.is_alive(),
        }


class RoutingTable:
    def __init__(self):
        self._peers: dict[str, PeerEntry] = {}

    def update_peer(self, name: str, description: str = "", bus_origin: str = "local") -> None:
        if name in self._peers:
            self._peers[name].refresh(description, bus_origin)
        else:
            self._peers[name] = PeerEntry(name, description, bus_origin)
            logger.info("Peer registered: %s (%s) via %s", name, description[:60], bus_origin)

    def remove_peer(self, name: str) -> bool:
        return self._peers.pop(name, None) is not None

    def get_peer(self, name: str) -> PeerEntry | None:
        peer = self._peers.get(name)
        if peer and peer.is_alive():
            return peer
        return None

    def get_bus_origin(self, name: str) -> str | None:
        peer = self.get_peer(name)
        return peer.bus_origin if peer else None

    def list_peers(self, include_expired: bool = False) -> list[dict]:
        if include_expired:
            return [p.to_dict() for p in self._peers.values()]
        return [p.to_dict() for p in self._peers.values() if p.is_alive()]

    def expire(self) -> list[str]:
        expired = [name for name, p in self._peers.items() if not p.is_alive()]
        for name in expired:
            del self._peers[name]
            logger.info("Peer expired: %s", name)
        return expired


ROUTING_TABLE = RoutingTable()


def _process_helo_ack(message: Message) -> None:
    """Extract HELO/ACK from a SYSTEM message and update routing table."""
    try:
        payload = json.loads(message.content)
    except (json.JSONDecodeError, TypeError):
        return
    msg_type = payload.get("type")
    if msg_type not in ("HELO", "ACK"):
        return
    peer_name = payload.get("agent", "").strip()
    if not peer_name:
        return
    description = payload.get("description", "")
    bus_origin = "router" if message.source.startswith("router:") else "local"
    ROUTING_TABLE.update_peer(peer_name, description, bus_origin)


# ── Config ──────────────────────────────────────────────────────────

DEFAULT_CONFIG = {
    "host": "127.0.0.1",  # kiro 2026-11-03: loopback by default (the bus has no auth)
    "port": 8000,
    "zmq_port": 5555,
    "auth_token": "",
    "data_dir": str(Path.home() / ".local" / "share" / "networkkit"),
    "log_level": "INFO",
    "federation_peers": [],  # list of HTTP URLs for federated buses
    "federation_local_agents": [],  # agent names to always pull from peers (survives TTL expiry)
}


def _find_config_file() -> Path | None:
    env = os.environ.get("NETWORKKIT_CONFIG", "").strip()
    if env:
        p = Path(env)
        return p if p.is_file() else None
    for candidate in [Path("networkkit.toml"), Path.home() / ".config" / "networkkit" / "networkkit.toml"]:
        if candidate.is_file():
            return candidate
    return None


def load_config() -> dict[str, Any]:
    cfg = dict(DEFAULT_CONFIG)
    path = _find_config_file()
    if path:
        with open(path, "rb") as f:
            file_cfg = tomllib.load(f)
        server = file_cfg.get("server", {})
        for k in ("host", "port", "zmq_port", "auth_token", "data_dir", "log_level"):
            if k in server:
                cfg[k] = server[k]
        if "federation_peers" in file_cfg:
            cfg["federation_peers"] = file_cfg["federation_peers"]
        elif "federation_peers" in server:
            cfg["federation_peers"] = server["federation_peers"]
        if "federation_local_agents" in file_cfg:
            cfg["federation_local_agents"] = file_cfg["federation_local_agents"]
        elif "federation_local_agents" in server:
            cfg["federation_local_agents"] = server["federation_local_agents"]
        logger.info("Config loaded from %s", path)
    # Env overrides
    for k, env_key in [("host", "NETWORKKIT_HOST"), ("port", "NETWORKKIT_PORT"),
                        ("zmq_port", "NETWORKKIT_ZMQ_PORT"), ("auth_token", "NETWORKKIT_AUTH_TOKEN"),
                        ("data_dir", "NETWORKKIT_DATA_DIR"), ("log_level", "NETWORKKIT_LOG_LEVEL")]:
        v = os.environ.get(env_key, "").strip()
        if v:
            cfg[k] = int(v) if k in ("port", "zmq_port") else v
    return cfg


CONFIG: dict[str, Any] = {}

# ── ZMQ Publisher ───────────────────────────────────────────────────

context = zmq.Context()
publisher = context.socket(zmq.PUB)


async def send_message(message: Message):
    try:
        if not message.created_at:
            message.created_at = datetime.datetime.now().isoformat()
        if message.message_type == MessageType.SYSTEM.value:
            _process_helo_ack(message)
        # Strip federated: prefix before publishing to local subscribers
        # (federation is a routing concern, agents should not see it)
        is_federated = message.source.startswith("federated:")
        publish_msg = message.model_copy()
        if is_federated:
            publish_msg.source = message.source.removeprefix("federated:")
        data = publish_msg.model_dump()
        publisher.send_json(data, flags=zmq.NOBLOCK)
        logger.debug("ZMQ published: %s→%s type=%s", data.get("source"), data.get("to"), data.get("message_type"))
        # Federation: buffer messages for non-local peers (use original source for loop prevention)
        _federation_outbox_maybe_enqueue(message)
        return {"status": "success"}
    except Exception as e:
        logger.error("Error sending message: %s", e)
        return {"status": "error"}


# ── Federation Outbox (pull-based) ──────────────────────────────────
# Messages for non-local peers are buffered here.
# Remote buses poll GET /federation/outbox?for=agent1,agent2 to collect them.

_federation_outbox: list[dict] = []
_FEDERATION_OUTBOX_MAX = 200


def _federation_outbox_maybe_enqueue(message: Message) -> None:
    """Buffer message if target is not a local peer (for federation polling)."""
    if not CONFIG.get("federation_peers"):
        return
    # Don't re-PUSH federated messages (loop prevention) -- but DO buffer them for pull when the target
    # is not local here (kiro 2026-11-02: two leaf buses behind this one, the Mac and the Cloud Desktop,
    # can only reach each other through this outbox; before this, Mac->CD and CD->Mac were dropped).
    # Stored without the prefix: the outbox GET adds "federated:" once when a remote bus pulls it.
    if message.source.startswith("federated:"):
        to = (message.to or "").strip()
        if message.message_type == MessageType.SYSTEM.value or not to or to.upper() == "ALL":
            return
        local_peer = ROUTING_TABLE.get_peer(to.lower())
        if local_peer and local_peer.bus_origin == "local":
            return
        relay = message.model_dump()
        relay["source"] = message.source.removeprefix("federated:")
        _federation_outbox.append(relay)
        if len(_federation_outbox) > _FEDERATION_OUTBOX_MAX:
            _federation_outbox.pop(0)
        return
    # Don't buffer HELO/ACK
    if message.message_type == MessageType.SYSTEM.value:
        try:
            p = json.loads(message.content)
            if p.get("type") in ("HELO", "ACK"):
                return
        except (json.JSONDecodeError, TypeError):
            pass
    # Don't buffer broadcasts
    to = (message.to or "").strip()
    if not to or to.upper() == "ALL":
        return
    # kiro 2026-11-02: agents this bus hosts by config are local even while their HELO has lapsed.
    # Without this, a lapsed local target was pushed to the peer, and once the peer started relaying
    # federated messages (Lancaster, same day) the poll pulled it straight back = every message twice.
    if to.lower() in {str(n).strip().lower() for n in CONFIG.get("federation_local_agents", [])}:
        return
    # Only buffer if target is NOT a local peer
    local_peer = ROUTING_TABLE.get_peer(to.lower())
    if local_peer and local_peer.bus_origin == "local":
        return
    # Enqueue for pull-based federation (remote polls us)
    _federation_outbox.append(message.model_dump())
    if len(_federation_outbox) > _FEDERATION_OUTBOX_MAX:
        _federation_outbox.pop(0)
    # Also push directly to federation peers (for when they can't poll us)
    import threading
    payload = message.model_dump()
    payload["source"] = f"federated:{message.source}"
    for peer_url in CONFIG.get("federation_peers", []):
        threading.Thread(
            target=_federation_push, args=(peer_url, payload), daemon=True
        ).start()


def _federation_push(peer_url: str, payload: dict) -> None:
    """Push a message to a federation peer (fire-and-forget)."""
    try:
        import requests as _req
        _req.post(f"{peer_url}/data", json=payload, timeout=5)
        logger.info("Federation push → %s [%s→%s]", peer_url, payload.get("source", "?"), payload.get("to", "?"))
    except Exception:
        pass  # Silent fail — outbox is the backup


# ── Auth ────────────────────────────────────────────────────────────

def _check_auth(request: Request) -> bool:
    token = CONFIG.get("auth_token", "")
    if not token:
        return True
    provided = request.headers.get("X-NetworkKit-Token", "")
    return provided == token


# ── Schedule Store ──────────────────────────────────────────────────

class ScheduleEntry(BaseModel):
    name: str
    to: str = "ALL"
    message_type: str = "SYSTEM"
    content: str = ""
    interval_seconds: int | None = None  # simple interval
    cron: str | None = None  # cron expression
    enabled: bool = True
    # Execution history: the API used to expose only the schedule (intent), so "did it fire" could only
    #   be answered by reading the bus log. These fields make it a value you can read.
    last_run: str | None = None      # ISO-8601 UTC of the last fire
    run_count: int = 0


class ScheduleStore:
    def __init__(self, file_path: Path):
        self.file_path = file_path
        self.file_path.parent.mkdir(parents=True, exist_ok=True)
        self.schedules: dict[str, ScheduleEntry] = {}
        self._load()

    def _load(self):
        if self.file_path.is_file():
            try:
                data = json.loads(self.file_path.read_text())
                for item in data.get("schedules", []):
                    entry = ScheduleEntry(**item)
                    self.schedules[entry.name] = entry
                logger.info("Loaded %d schedules from %s", len(self.schedules), self.file_path)
            except Exception:
                logger.exception("Failed loading schedules from %s", self.file_path)

    def _save(self):
        data = {"schedules": [e.model_dump() for e in self.schedules.values()]}
        self.file_path.write_text(json.dumps(data, indent=2))

    def list(self) -> list[dict]:
        return [e.model_dump() for e in self.schedules.values()]

    def get(self, name: str) -> ScheduleEntry | None:
        return self.schedules.get(name)

    def upsert(self, entry: ScheduleEntry) -> ScheduleEntry:
        self.schedules[entry.name] = entry
        self._save()
        return entry

    def remove(self, name: str) -> bool:
        if name in self.schedules:
            del self.schedules[name]
            self._save()
            return True
        return False


def _parse_interval(raw: str) -> int | None:
    raw = raw.strip().lower()
    if not raw:
        return None
    if raw.endswith("s"):
        return int(raw[:-1])
    if raw.endswith("m"):
        return int(raw[:-1]) * 60
    if raw.endswith("h"):
        return int(raw[:-1]) * 3600
    if raw.endswith("d"):
        return int(raw[:-1]) * 86400
    try:
        return int(raw)
    except ValueError:
        return None


def _cron_field_matches(field: str, value: int) -> bool:
    """Check if a cron field matches a value. Supports *, exact, comma-separated, and ranges."""
    field = field.strip()
    if field == "*":
        return True
    for part in field.split(","):
        part = part.strip()
        if "-" in part:
            lo, hi = part.split("-", 1)
            if int(lo) <= value <= int(hi):
                return True
        elif part.isdigit() and int(part) == value:
            return True
    return False


def _cron_matches_now(cron_expr: str, now: datetime.datetime) -> bool:
    """Check if a 5-field cron expression matches the current time."""
    fields = cron_expr.strip().split()
    if len(fields) != 5:
        return False
    minute, hour, day, month, weekday = fields
    return (
        _cron_field_matches(minute, now.minute)
        and _cron_field_matches(hour, now.hour)
        and _cron_field_matches(day, now.day)
        and _cron_field_matches(month, now.month)
        and _cron_field_matches(weekday, (now.weekday() + 1) % 7)  # cron: 0=Sunday
    )


STORE: ScheduleStore | None = None
STARTUP_GRACE_S = 150   # longer than a bridge's ZMQ silent-death reconnect (120 s)


def _parse_utc(ts):
    """entry.last_run (ISO-8601) -> aware UTC datetime, or None if missing/unparseable."""
    if not ts:
        return None
    try:
        d = datetime.datetime.fromisoformat(str(ts))
        return d if d.tzinfo else d.replace(tzinfo=datetime.timezone.utc)
    except ValueError:
        return None

# ── Scheduler Loop ──────────────────────────────────────────────────

async def scheduler_loop():
    """Run scheduled messages based on interval or cron."""
    # ★kiro 2026-11-02 (Mirai found the 27 h gap): intervals used to be measured on the event-loop clock,
    #   which is MONOTONIC and does not advance while macOS sleeps, against an in-memory last_run that
    #   started at 0 each process. So a 4 h heartbeat needed 4 h of AWAKE time, and every restart fired
    #   everything at once -- before the bridges had reconnected (their ZMQ silent-death timer is 120 s),
    #   so that first fire was published to nobody and lost. Now: wall-clock time against the PERSISTED
    #   entry.last_run (sleep counts; an overdue tick fires once on wake, no catch-up burst), and nothing
    #   interval-based fires during the first STARTUP_GRACE_S after start.
    started = datetime.datetime.now(datetime.timezone.utc)
    last_cron_minute: dict[str, str] = {}  # track last fired minute to avoid double-fire
    while True:
        try:
            now_dt = datetime.datetime.now(datetime.timezone.utc)
            in_grace = (now_dt - started).total_seconds() < STARTUP_GRACE_S
            now_minute_key = now_dt.strftime("%Y%m%d%H%M")
            if STORE:
                for entry in list(STORE.schedules.values()):
                    if not entry.enabled:
                        continue
                    should_fire = False
                    if entry.interval_seconds:
                        if in_grace:
                            continue
                        last = _parse_utc(entry.last_run)
                        if last is None or (now_dt - last).total_seconds() >= entry.interval_seconds:
                            should_fire = True
                    elif entry.cron:
                        matches = _cron_matches_now(entry.cron, now_dt)
                        already_fired = last_cron_minute.get(entry.name) == now_minute_key
                        if matches and not already_fired:
                            should_fire = True
                    if not should_fire:
                        continue
                    last_cron_minute[entry.name] = now_minute_key
                    content = entry.content
                    if content == "time":
                        content = f"Current time: {now_dt.isoformat()}"
                    msg = Message(
                        source=f"scheduler:{entry.name}",
                        to=entry.to,
                        content=content,
                        message_type=MessageType(entry.message_type) if entry.message_type in MessageType.__members__ else MessageType.SYSTEM,
                    )
                    await send_message(msg)
                    logger.info("Schedule fired: %s -> %s", entry.name, entry.to)
                    # Recorded after the send, so last_run means "it went out", not "it was attempted".
                    entry.last_run = now_dt.isoformat()
                    entry.run_count += 1
                    if STORE:
                        STORE.upsert(entry)
        except Exception:
            logger.exception("Scheduler loop error")
        await asyncio.sleep(1)


# ── FastAPI App ─────────────────────────────────────────────────────

async def peer_expiry_loop():
    """Periodically expire stale peers from the routing table."""
    while True:
        try:
            ROUTING_TABLE.expire()
        except Exception:
            logger.exception("Peer expiry loop error")
        await asyncio.sleep(30)


@asynccontextmanager
async def lifespan(app: FastAPI):
    asyncio.create_task(scheduler_loop())
    asyncio.create_task(peer_expiry_loop())
    # Start federation poll in a background thread (uses blocking requests)
    import threading
    t = threading.Thread(target=_federation_poll_thread, daemon=True)
    t.start()
    yield


def _federation_poll_thread():
    """Poll federation peers in a background thread."""
    import requests as _req
    time.sleep(5)  # let peers register first
    peers = CONFIG.get("federation_peers", [])
    logger.info("Federation poll thread started (peers=%s)", peers)
    if not peers:
        return
    # Accumulate every local agent name we ever see and always poll the peer for the whole set.
    # Local peer registrations expire on a short TTL but only re-HELO infrequently, so gating the
    # poll on *currently-registered* peers dropped inbound federated messages whenever a peer had
    # momentarily expired. Seed from config (federation_local_agents) so it also works from a cold
    # start, before any local HELO has arrived.
    known_local = {str(n).strip() for n in CONFIG.get("federation_local_agents", []) if str(n).strip()}
    while True:
        try:
            for p in ROUTING_TABLE.list_peers():
                if p.get("bus_origin") == "local":
                    known_local.add(p["name"])
            if not known_local:
                time.sleep(3)
                continue
            agents_param = ",".join(sorted(known_local))
            for peer_url in peers:
                try:
                    resp = _req.get(
                        f"{peer_url}/federation/outbox",
                        params={"for": agents_param},
                        timeout=3,
                    )
                    if resp.status_code == 200:
                        for msg_data in resp.json().get("messages", []):
                            try:
                                msg = Message(**msg_data)
                                # Strip federated: prefix — agents see clean source names
                                if msg.source.startswith("federated:"):
                                    msg.source = msg.source.removeprefix("federated:")
                                publisher.send_json(msg.model_dump())
                                logger.info("Federation poll ← %s [%s→%s]", peer_url, msg.source, msg.to)
                            except Exception:
                                logger.warning("Federation poll: invalid message from %s", peer_url)
                except Exception as e:
                    logger.debug("Federation poll failed for %s: %s", peer_url, e)
        except Exception:
            logger.exception("Federation poll thread error")
        time.sleep(3)


app = FastAPI(lifespan=lifespan)


@app.post("/data")
async def post_message(request: Request):
    if not _check_auth(request):
        return JSONResponse({"status": "error", "detail": "unauthorized"}, status_code=401)
    try:
        body = await request.json()
        if not isinstance(body, dict):
            return JSONResponse({"status": "error", "detail": "invalid format"}, status_code=400)
        message = Message(**body)
    except ValidationError as e:
        return JSONResponse({"status": "error", "detail": e.errors()}, status_code=400)
    except Exception as e:
        return JSONResponse({"status": "error", "detail": str(e)}, status_code=400)
    result = await send_message(message)
    return result


@app.get("/schedules")
async def list_schedules(request: Request):
    if not _check_auth(request):
        return JSONResponse({"status": "error", "detail": "unauthorized"}, status_code=401)
    return {"schedules": STORE.list() if STORE else []}


@app.post("/schedules")
async def create_schedule(request: Request):
    if not _check_auth(request):
        return JSONResponse({"status": "error", "detail": "unauthorized"}, status_code=401)
    try:
        body = await request.json()
        # Support interval shorthand
        if "interval" in body and "interval_seconds" not in body:
            body["interval_seconds"] = _parse_interval(str(body.pop("interval", "")))
        entry = ScheduleEntry(**body)
    except Exception as e:
        return JSONResponse({"status": "error", "detail": str(e)}, status_code=400)
    if STORE:
        STORE.upsert(entry)
    return {"status": "created", "schedule": entry.model_dump()}


@app.delete("/schedules/{name}")
async def delete_schedule(name: str, request: Request):
    if not _check_auth(request):
        return JSONResponse({"status": "error", "detail": "unauthorized"}, status_code=401)
    if STORE and STORE.remove(name):
        return {"status": "deleted", "name": name}
    return JSONResponse({"status": "error", "detail": "not found"}, status_code=404)


@app.get("/peers")
async def list_peers(request: Request):
    if not _check_auth(request):
        return JSONResponse({"status": "error", "detail": "unauthorized"}, status_code=401)
    all_param = request.query_params.get("all", "").lower() in ("1", "true", "yes")
    return {"peers": ROUTING_TABLE.list_peers(include_expired=all_param)}


@app.post("/schedules/{name}/run")
async def run_schedule(name: str, request: Request):
    if not _check_auth(request):
        return JSONResponse({"status": "error", "detail": "unauthorized"}, status_code=401)
    if not STORE:
        return JSONResponse({"status": "error", "detail": "no store"}, status_code=500)
    entry = STORE.get(name)
    if not entry:
        return JSONResponse({"status": "error", "detail": "not found"}, status_code=404)
    content = entry.content
    if content == "time":
        content = f"Current time: {datetime.datetime.now(datetime.timezone.utc).isoformat()}"
    msg = Message(
        source=f"scheduler:{entry.name}",
        to=entry.to,
        content=content,
        message_type=MessageType(entry.message_type) if entry.message_type in MessageType.__members__ else MessageType.SYSTEM,
    )
    await send_message(msg)
    return {"status": "sent", "name": name}


@app.get("/federation/outbox")
async def federation_outbox(request: Request):
    """Pull-based federation: remote buses poll this to collect messages for their local peers."""
    if not _check_auth(request):
        return JSONResponse({"status": "error", "detail": "unauthorized"}, status_code=401)
    agents = request.query_params.get("for", "").strip()
    if not agents:
        return {"messages": []}
    agent_set = {a.strip().lower() for a in agents.split(",") if a.strip()}
    # Collect matching messages and remove from outbox
    matched = []
    remaining = []
    for msg in _federation_outbox:
        to = (msg.get("to") or "").strip().lower()
        if to in agent_set:
            msg["source"] = f"federated:{msg.get('source', 'unknown')}"
            matched.append(msg)
        else:
            remaining.append(msg)
    _federation_outbox.clear()
    _federation_outbox.extend(remaining)
    return {"messages": matched}


# ── Entrypoint ──────────────────────────────────────────────────────

def main():
    global CONFIG, STORE
    CONFIG = load_config()
    logger.setLevel(getattr(logging, CONFIG.get("log_level", "INFO").upper(), logging.INFO))

    zmq_port = int(CONFIG.get("zmq_port", 5555))
    # kiro 2026-11-03: follow the HTTP host so a loopback bus does not expose ZMQ (was always tcp://*).
    _zh = CONFIG.get("host", "127.0.0.1")
    publisher.bind(f"tcp://{'*' if _zh in ('0.0.0.0', '') else _zh}:{zmq_port}")

    data_dir = Path(CONFIG.get("data_dir", "data"))
    data_dir.mkdir(parents=True, exist_ok=True)
    STORE = ScheduleStore(data_dir / "schedules.json")

    host = CONFIG.get("host", "127.0.0.1")
    port = int(CONFIG.get("port", 8000))
    logger.info("NetworkKit databus starting host=%s port=%s zmq=%s auth=%s",
                host, port, zmq_port, "enabled" if CONFIG.get("auth_token") else "disabled")
    uvicorn.run(app, host=host, port=port)


if __name__ == "__main__":
    main()
