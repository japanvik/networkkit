"""Plain (sync) client for sending one message to the NetworkKit bus.

Scripts and daemons import ``send()`` instead of hand-rolling the POST.
"""
import json
import os

import requests


class SendError(Exception):
    """Raised when a message could not be sent.

    ``usage`` is True for caller mistakes (missing/invalid arguments), False for
    bus or connection failures.
    """

    def __init__(self, reason: str, usage: bool = False):
        super().__init__(reason)
        self.reason = reason
        self.usage = usage


def _check_name(label: str, value) -> str:
    if not isinstance(value, str) or not value or any(c.isspace() for c in value):
        raise SendError(f"{label} must be non-empty with no whitespace: {value!r}", usage=True)
    return value


def send(to, text, source=None, type="CHAT", id=None, reply_to=None, bus=None) -> dict:
    sender = source or os.environ.get("AGENT_NAME")
    if not sender:
        raise SendError("no sender: pass --source or set AGENT_NAME (refusing to guess the sender)", usage=True)
    _check_name("source", sender)
    _check_name("to", to)
    if text is None or not str(text).strip():
        raise SendError("empty message body", usage=True)

    if str(text).strip().startswith("{"):
        content = text
    else:
        content = json.dumps({"text": text}, ensure_ascii=False)

    body = {"source": sender, "to": to, "content": content, "message_type": type}
    if id:
        body["id"] = id
    if reply_to:
        body["in_reply_to"] = reply_to

    base = bus or os.environ.get("NETWORKKIT_BUS_URL", "http://127.0.0.1:8000")
    headers = {"Content-Type": "application/json"}
    token = os.environ.get("NETWORKKIT_AUTH_TOKEN", "")
    if token:
        headers["X-NetworkKit-Token"] = token

    try:
        r = requests.post(f"{base.rstrip('/')}/data", json=body, headers=headers, timeout=10)
    except requests.RequestException as exc:
        raise SendError(f"cannot reach bus at {base}: {exc}") from exc

    code = getattr(r, "status_code", 200)
    try:
        data = r.json()
    except ValueError:
        raise SendError(f"bus returned non-JSON response (HTTP {code})")
    if not isinstance(data, dict) or data.get("status") != "success":
        reason = None
        if isinstance(data, dict):
            reason = data.get("reason") or data.get("error") or data.get("detail") or data.get("message")
        raise SendError(str(reason or f"bus did not report success (HTTP {code}): {data!r}"))
    return data
