"""Tests for the netkit send CLI fixes (NetworkKit 0.2.1).

Fake bus: monkeypatch requests.post / requests.get inside networkkit.cli.
Nothing reaches the real bus. One test per change in the brief, plus the
stdin $HOME / backticks / quotes byte-for-byte check.
"""
import json
import sys
import pytest
import requests
import networkkit.cli as cli
from io import StringIO


class FakeResponse:
    def __init__(self, payload):
        self._payload = payload
    def json(self):
        return self._payload


class FakeStdin:
    def __init__(self, text, tty=False):
        self._text = text
        self._tty = tty
    def read(self):
        return self._text
    def isatty(self):
        return self._tty


@pytest.fixture(autouse=True)
def _sender(monkeypatch):
    # every test runs with a sender unless it removes it; never depend on the caller's shell (kiro 12-22)
    monkeypatch.setenv("AGENT_NAME", "kiro")


def run_send(monkeypatch, args, stdin_text=None, tty=False, response=None):
    """Run `netkit send` through cli.main() with a fake bus."""
    monkeypatch.setattr(sys, "argv", ["netkit", "send"] + args)
    if stdin_text is not None:
        monkeypatch.setattr(sys, "stdin", FakeStdin(stdin_text, tty))
    out = StringIO()
    err = StringIO()
    monkeypatch.setattr(sys, "stdout", out)
    monkeypatch.setattr(sys, "stderr", err)
    posted = []
    def fake_post(url, json=None, headers=None, timeout=None):
        posted.append({"url": url, "json": json})
        return FakeResponse(response or {"status": "success"})
    monkeypatch.setattr(requests, "post", fake_post)
    code = 0
    try:
        cli.main()
    except SystemExit as exc:
        code = exc.code if isinstance(exc.code, int) else 0
    return {"exit": code, "stdout": out.getvalue(), "stderr": err.getvalue(), "posted": posted}


# change 1: body from stdin or file; content optional

def test_stdin_body_is_sent(monkeypatch):
    r = run_send(monkeypatch, ["--to", "kiro"], stdin_text="hello kiro")
    assert r["exit"] == 0
    assert len(r["posted"]) == 1
    assert r["posted"][0]["json"]["content"] == json.dumps({"text": "hello kiro"})

def test_file_body_is_sent(monkeypatch, tmp_path):
    f = tmp_path / "body.txt"
    f.write_text("hello kiro")
    r = run_send(monkeypatch, ["--to", "kiro", "-f", str(f)])
    assert r["exit"] == 0
    assert len(r["posted"]) == 1
    assert r["posted"][0]["json"]["content"] == json.dumps({"text": "hello kiro"})

def test_tty_and_no_content_exits_2(monkeypatch):
    r = run_send(monkeypatch, [], stdin_text="", tty=True)
    assert r["exit"] == 2
    assert r["posted"] == []

def test_empty_body_exits_2(monkeypatch):
    r = run_send(monkeypatch, [""])
    assert r["exit"] == 2
    assert r["posted"] == []

# change 2: \n replacement only for argv body; stdin/file byte-for-byte

def test_argv_body_keeps_newline_replacement(monkeypatch):
    r = run_send(monkeypatch, ["a\\nb", "--to", "kiro"])
    assert r["posted"][0]["json"]["content"] == json.dumps({"text": "a\nb"})

def test_stdin_body_is_byte_for_byte(monkeypatch):
    body = "$HOME `pwd` \"quoted\""
    r = run_send(monkeypatch, ["--to", "kiro"], stdin_text=body)
    assert r["posted"][0]["json"]["content"] == json.dumps({"text": body})

# change 3: keep the {"text": ...} wrap

def test_plain_body_is_wrapped(monkeypatch):
    r = run_send(monkeypatch, ["hello", "--to", "kiro"])
    assert r["posted"][0]["json"]["content"] == json.dumps({"text": "hello"})

# change 4: --source default = env AGENT_NAME; exit 2 if neither

def test_source_defaults_to_agent_name_env(monkeypatch):
    monkeypatch.setenv("AGENT_NAME", "koharu")
    r = run_send(monkeypatch, ["hello", "--to", "kiro"])
    assert r["posted"][0]["json"]["source"] == "koharu"

def test_no_source_and_no_env_exits_2(monkeypatch):
    monkeypatch.delenv("AGENT_NAME", raising=False)
    r = run_send(monkeypatch, ["hello", "--to", "kiro"])
    assert r["exit"] == 2
    assert r["posted"] == []

# change 5: --to required; remove ALL default; explicit ALL works

def test_to_is_required(monkeypatch):
    r = run_send(monkeypatch, ["hello"])
    assert r["exit"] == 2
    assert r["posted"] == []

def test_to_all_written_explicitly_works(monkeypatch):
    r = run_send(monkeypatch, ["hello", "--to", "ALL"])
    assert r["exit"] == 0
    assert r["posted"][0]["json"]["to"] == "ALL"

# change 6: shape check --to/--source non-empty, no spaces (no --force)

def test_shape_check_rejects_spaces(monkeypatch):
    r = run_send(monkeypatch, ["hello", "--to", "a b"])
    assert r["exit"] == 2
    assert r["posted"] == []

# change 7: exit 0 only if {"status": "success"}; error -> exit 1 with reason

def test_success_response_exits_0(monkeypatch):
    r = run_send(monkeypatch, ["hello", "--to", "kiro"], response={"status": "success"})
    assert r["exit"] == 0

def test_bus_error_exits_1_with_reason(monkeypatch):
    r = run_send(monkeypatch, ["hello", "--to", "kiro"],
          response={"status": "error", "reason": "bus down"})
    assert r["exit"] == 1
    assert "bus down" in r["stderr"]

# change 8: --id and --reply-to; do not invent an id

def test_id_and_reply_to_flags(monkeypatch):
    r = run_send(monkeypatch, ["hello", "--to", "kiro", "--id", "m1", "--reply-to", "m0"])
    assert r["posted"][0]["json"]["id"] == "m1"
    assert r["posted"][0]["json"]["in_reply_to"] == "m0"

def test_no_id_is_not_invented(monkeypatch):
    r = run_send(monkeypatch, ["hello", "--to", "kiro"])
    assert "id" not in r["posted"][0]["json"]

# change 9: one stdout line on success

def test_success_prints_one_line(monkeypatch):
    r = run_send(monkeypatch, ["hello", "--to", "kiro"],
          response={"status": "success"})
    assert r["stdout"] == "sent -> kiro (5 bytes)\n"   # bytes of the message itself, as agent-say printed

# change 10: send() in networkkit/client.py, plain function, raises SendError

def test_client_send_is_plain():
    import networkkit.client as client
    assert hasattr(client, "send")
    assert hasattr(client, "SendError")

def test_client_send_success(monkeypatch):
    import networkkit.client as client
    posted = []
    def fake_post(url, json=None, headers=None, timeout=None):
        posted.append({"url": url, "json": json})
        return FakeResponse({"status": "success"})
    monkeypatch.setattr(requests, "post", fake_post)
    out = client.send(to="kiro", text="hello")
    assert out.get("status") == "success"
    assert len(posted) == 1

def test_client_send_raises_send_error(monkeypatch):
    import networkkit.client as client
    def fake_post(url, json=None, headers=None, timeout=None):
        return FakeResponse({"status": "error", "reason": "bus down"})
    monkeypatch.setattr(requests, "post", fake_post)
    with pytest.raises(client.SendError) as e:
        client.send(to="kiro", text="hello")
    assert "bus down" in str(e.value)

def test_cmd_send_uses_client_send(monkeypatch):
    import networkkit.client as client
    called = []
    def fake_send(to=None, text=None, source=None, type="CHAT", id=None, reply_to=None, bus=None):
        called.append({"to": to, "text": text})
        return {"status": "success"}
    monkeypatch.setattr(client, "send", fake_send)
    r = run_send(monkeypatch, ["hello", "--to", "kiro"])
    assert len(called) == 1
    assert called[0]["to"] == "kiro"
