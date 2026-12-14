# Restless in Python

## How to add it today

There **is** a Python SDK now:
[GeltraxGT/restless-python](https://github.com/GeltraxGT/restless-python),
implemented from `SPEC.md` + this page alone (the stranger test — not
ported from the TypeScript client) and proven end-to-end against the
reference demo server: piggybacked subscribe + snapshot, live diffs on a
second client, action ack, ping, disconnect → resume replay, and
offline-outbox flush exactly-once. Python 3.12+, **standard library
only, zero dependencies** — the RFC 6455 WebSocket client (handshake,
client masking, ping/pong, fragmentation reassembly) is in-tree. The
distribution name is `restless-client`; the import package is
`restless_client`.

**Not on PyPI yet** — install from git, or run from a checkout:

```bash
pip install git+https://github.com/GeltraxGT/restless-python
# or, from a clone, no install at all:
PYTHONPATH=src python3 your_app.py
```

Do not `pip install restless-client` expecting this SDK — that PyPI
name is not ours and is not published by this project.

### Executed example

Run against the reference demo server (`npm run demo` in this repo,
token `demo`, fresh board) with the SDK above. This exact script was
executed; the output below it is real, not illustrative:

```python
import time

from restless_client import RestlessClient

boards = []
client = RestlessClient("ws://127.0.0.1:4731/restless", token="demo")
# Register before connect(): the subscription piggybacks in hello.
client.live("tasks", {}, boards.append)
print("resumed:", client.connect())          # False first time

while not boards:                            # wait for the snapshot
    time.sleep(0.02)
print("snapshot:", boards[-1]["count"], "tasks,", boards[-1]["open"], "open")

result = client.call("create", {"title": "Ship it"}, timeout=5)
print("ack:", result["task"]["id"], result["task"]["title"])
while boards[-1]["count"] != 7:              # diff lands in the callback
    time.sleep(0.02)
print("after diff:", boards[-1]["count"], "tasks,", boards[-1]["open"], "open")
print("ping ok:", client.ping() >= 0)

client.disconnect()
fut = client.call("toggle", {"id": "t2"}, wait=False)   # offline outbox
print("queued offline:", len(client.outbox))
print("resumed:", client.connect())          # resume replay + flush
print("offline ack:", fut.result(timeout=5)["task"]["id"],
      "done =", fut.result(timeout=5)["task"]["done"])
client.close()
```

```text
resumed: False
snapshot: 6 tasks, 5 open
ack: t7 Ship it
after diff: 7 tasks, 6 open
ping ok: True
queued offline: 1
resumed: True
offline ack: t2 done = True
```

The SDK repo's own `examples/demo.py` covers the two-client flow
(second-client live diff, resume replay of a missed create, offline
flush exactly-once) and prints `PASS` lines ending in `ALL PASS`.

### API and status

| Piece | Status |
|---|---|
| `RestlessClient(url, token=…)` + `connect()` → `resumed: bool` | ✅ published proof |
| `live(query, args, callback)` → `Subscription` (`.state`, `.unsubscribe()`); may be called before `connect()` (piggybacked) | ✅ published proof |
| `call(name, args, timeout=…, wait=True)` → ack result; `wait=False` → `Future`; server errors raise `RestlessError` (`.code`, `.message`) | ✅ published proof |
| Offline outbox: calls while disconnected queue FIFO, flush on reconnect with unchanged ids/idempotency keys | ✅ published proof |
| Resume: `sessionId` + `lastSeq` + `resumeToken`, missed frames replay after welcome, else fresh re-snapshot | ✅ published proof |
| `ping()` → round-trip seconds; `disconnect()` keeps session/subs/outbox; `close()` | ✅ published proof |
| Negotiates `piggyback` + `batch` + `compression: "zlib"` + `bulkSnapshot`; handles `batch`/`compressed` frames, snapshot-replaces-replica any time | ✅ published proof (compressed frames unit-tested, not observed live — see limits) |
| PyPI release (`pip install restless-client`) | 🗺 roadmap — install from git for now |

Callbacks run on a background reader thread with a deep copy of the
replica; exceptions in a callback are captured to `client.errors` /
`on_error` and never kill the reader.

### Honest limits

- **No optimistic overlay, no HTTP bootstrap, no edge boot
  (`bootSeq`)** — replicas render only authoritative server state.
- **In-memory outbox only** — a process restart loses queued actions
  (their futures with it); nothing is disk-persisted.
- **No automatic reconnect** — after `disconnect()` or a drop, call
  `connect()` again to resume; backoff policy is the caller's.
- **Synchronous API only** — no `asyncio` variant; `call()` blocks the
  calling thread (`wait=False` + `Future` is the escape hatch).
- **`wss://` is code-complete but UNVERIFIED** against a TLS server
  (verified over plain `ws://` on loopback only); certificate
  verification stays on by default.
- **Compressed frames are unit-tested, not observed live** — the demo
  server negotiated zlib and sent `batch` frames in E2E, but no frame
  crossed the 1024-byte compression threshold in the test flow.
- **Not on PyPI yet** (above), and no per-call retry timer: a call
  whose ack never arrives blocks until its `timeout`.

Stranger-test result: **no blocking spec gaps** — the client passed
E2E against the reference server on the first run; the ambiguities hit
and the assumptions taken are recorded in the SDK repo's
`SPEC-GAPS.md`.

Raw frames remain a supported path, and Python's standard library is
enough: `socket`/`ssl` for the WebSocket, `json` for frames. The
complete minimal client below is what the SDK wraps. (If you already
use the third-party [`websockets`](https://websockets.readthedocs.io/)
package, it replaces the `_WS` class below with `websockets.connect()`
and `await ws.send/recv`; the frame handling is identical. That variant
is illustrative here — the stdlib version is the one verified, see
[verification status](README.md#snippet-verification-status).)

## The whole client (raw frames, stdlib only)

Save as `restless_raw.py`. It implements connect/auth, subscribe,
snapshot+diff replica, actions with an offline outbox, and resume.
`capabilities: {}` in hello is deliberate: an extended hello (welcome
carries a `resumeToken`) that opts into nothing — no `batch` or
`compressed` frames, so the shapes handled here are the whole protocol.

```python
"""Minimal Restless protocol v1 client, Python standard library only.

Speaks raw frames (see ../../SPEC.md). Sends `capabilities: {}` in hello:
an extended hello (so welcome carries a resumeToken) that opts into
nothing — no batch/compressed frames, no bulk-snapshot substitution,
so the frame shapes below are the whole protocol you must handle.
"""
import base64, copy, json, os, socket, ssl, struct, uuid
from urllib.parse import urlparse


def apply_patch(doc, patch):
    """Apply Restless patch ops (set/delete/splice); returns a new doc."""
    root = copy.deepcopy(doc)
    for op in patch:
        path = op["path"]
        if op["op"] == "set" and not path:
            root = copy.deepcopy(op["value"]); continue
        parent = root
        for seg in path[:-1]:
            parent = parent[seg]
        if op["op"] == "set":
            key = path[-1]
            if isinstance(parent, list) and key == len(parent):
                parent.append(copy.deepcopy(op["value"]))
            else:
                parent[key] = copy.deepcopy(op["value"])
        elif op["op"] == "delete":
            del parent[path[-1]]          # dict key, or list index (splices out)
        elif op["op"] == "splice":
            target = root
            for seg in path:
                target = target[seg]
            target[op["index"]:op["index"] + op["deleteCount"]] = \
                copy.deepcopy(op["items"])
        else:
            raise ValueError(f"unknown patch op {op['op']!r}")
    return root


class _WS:
    """Just enough RFC 6455 client: handshake, masked text send, frame recv."""
    def __init__(self, url):
        u = urlparse(url)
        self.sock = socket.create_connection((u.hostname, u.port or 80), timeout=10)
        if u.scheme == "wss":
            self.sock = ssl.create_default_context().wrap_socket(
                self.sock, server_hostname=u.hostname)
        key = base64.b64encode(os.urandom(16)).decode()
        path = u.path or "/"
        if u.query: path += "?" + u.query
        self.sock.sendall((
            f"GET {path} HTTP/1.1\r\nHost: {u.hostname}:{u.port}\r\n"
            "Upgrade: websocket\r\nConnection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n"
        ).encode())
        resp = b""
        while b"\r\n\r\n" not in resp:
            chunk = self.sock.recv(4096)
            if not chunk: raise ConnectionError("handshake closed")
            resp += chunk
        if b" 101 " not in resp.split(b"\r\n", 1)[0]:
            raise ConnectionError(f"handshake failed: {resp.splitlines()[0]!r}")
        self.buf = resp.split(b"\r\n\r\n", 1)[1]   # bytes past the headers

    def _read(self, n):
        while len(self.buf) < n:
            chunk = self.sock.recv(65536)
            if not chunk: raise ConnectionError("socket closed")
            self.buf += chunk
        out, self.buf = self.buf[:n], self.buf[n:]
        return out

    def send_text(self, text):
        data = text.encode()
        mask = os.urandom(4)
        head = bytearray([0x81])                    # FIN + text
        if len(data) < 126: head.append(0x80 | len(data))
        elif len(data) < 65536: head.append(0x80 | 126); head += struct.pack(">H", len(data))
        else: head.append(0x80 | 127); head += struct.pack(">Q", len(data))
        head += mask
        self.sock.sendall(bytes(head) + bytes(b ^ mask[i % 4] for i, b in enumerate(data)))

    def recv_text(self):
        payload = b""
        while True:
            b0, b1 = self._read(2)
            fin, opcode = b0 & 0x80, b0 & 0x0F
            length = b1 & 0x7F
            if length == 126: length = struct.unpack(">H", self._read(2))[0]
            elif length == 127: length = struct.unpack(">Q", self._read(8))[0]
            mask = self._read(4) if b1 & 0x80 else None
            data = self._read(length)
            if mask: data = bytes(b ^ mask[i % 4] for i, b in enumerate(data))
            if opcode == 0x9:                       # ping -> pong (echo payload)
                self._send_control(0x8A, data); continue
            if opcode == 0x8: raise ConnectionError("server closed the socket")
            payload += data                          # text / continuation
            if fin: return payload.decode()

    def _send_control(self, first_byte, data):
        mask = os.urandom(4)
        self.sock.sendall(bytes([first_byte, 0x80 | len(data)]) + mask +
                          bytes(b ^ mask[i % 4] for i, b in enumerate(data)))

    def close(self):
        try: self._send_control(0x88, b"")
        except OSError: pass
        self.sock.close()


class Restless:
    """Connect/auth, subscribe, snapshot+diff replica, actions with an
    offline outbox, and resume. One reader loop: call pump() (or run it
    in a thread) to process frames."""
    def __init__(self, url, token=None):
        self.url, self.token = url, token
        self.ws = None
        self.session_id = self.resume_token = None
        self.last_seq = 0
        self.replicas = {}       # subscription id -> current value
        self.subscriptions = {}  # subscription id -> (query, args)
        self.outbox = []         # action frames queued while offline
        self.pending = {}        # action id -> frame (awaiting ack/error)
        self.results = {}        # action id -> ack result / error frame

    def connect(self):
        self.ws = _WS(self.url)
        hello = {"type": "hello", "protocol": 1, "capabilities": {}}
        if self.token: hello["token"] = self.token
        if self.session_id:      # resume attempt; server decides
            hello.update(sessionId=self.session_id, lastSeq=self.last_seq)
            if self.resume_token: hello["resumeToken"] = self.resume_token
        self._send(hello)
        welcome = self._recv()
        if welcome["type"] == "error":
            raise ConnectionError(f"{welcome['code']}: {welcome['message']}")
        assert welcome["type"] == "welcome", welcome
        self.session_id = welcome["sessionId"]
        self.resume_token = welcome.get("resumeToken", self.resume_token)
        if not welcome["resumed"]:
            # Fresh session: subscriptions did not survive; re-subscribe
            # and accept fresh snapshots. (On resumed=True the missed
            # frames replay right after welcome — pump() applies them.)
            self.last_seq = welcome["seq"]
            for sub_id, (query, args) in self.subscriptions.items():
                self._send({"type": "subscribe", "id": sub_id,
                            "query": query, "args": args})
        for frame in self.outbox:    # flush offline queue, keys unchanged
            self._send(frame)
        self.outbox.clear()
        return welcome["resumed"]

    def subscribe(self, sub_id, query, args=None):
        self.subscriptions[sub_id] = (query, args or {})
        if self.ws:
            self._send({"type": "subscribe", "id": sub_id,
                        "query": query, "args": args or {}})

    def call(self, name, args=None):
        """Queue/send an action; returns its id. Result lands in
        self.results[id] when the ack (or error) frame is pumped."""
        frame = {"type": "action", "id": "a-" + uuid.uuid4().hex[:8],
                 "name": name, "args": args or {},
                 "idempotencyKey": uuid.uuid4().hex}  # stable across retries
        self.pending[frame["id"]] = frame
        if self.ws: self._send(frame)
        else: self.outbox.append(frame)              # offline queue
        return frame["id"]

    def disconnect(self):
        if self.ws: self.ws.close()
        self.ws = None

    def pump(self, timeout=5.0):
        """Process one frame. Returns it, or None on timeout."""
        self.ws.sock.settimeout(timeout)
        try:
            frame = self._recv()
        except (TimeoutError, socket.timeout):
            return None
        finally:
            self.ws.sock.settimeout(10)
        if "seq" in frame and frame["type"] != "welcome":
            # Advance only as frames are applied: welcome.seq is not
            # proof the replay after it was applied.
            self.last_seq = max(self.last_seq, frame["seq"])
        kind = frame["type"]
        if kind == "snapshot":   # also replaces a replica wholesale, any time
            self.replicas[frame["id"]] = frame["data"]
        elif kind == "diff":
            self.replicas[frame["id"]] = apply_patch(
                self.replicas[frame["id"]], frame["patch"])
        elif kind in ("ack", "error") and frame.get("id") in self.pending:
            self.results[frame["id"]] = frame.get("result", frame)
            del self.pending[frame["id"]]
        return frame

    def _send(self, frame):
        self.ws.send_text(json.dumps(frame))

    def _recv(self):
        return json.loads(self.ws.recv_text())
```

## Using it: the task-board flow

Against the server from [node-typescript.md](node-typescript.md) (or
`npm run demo` — same `tasks`/`create`/`toggle` shapes, token `demo`):

```python
from restless_raw import Restless

c = Restless("ws://127.0.0.1:4731/restless", token="demo")
resumed = c.connect()                  # hello/auth -> welcome
print("resumed:", resumed)             # False first time

c.subscribe("s1", "tasks", {})
frame = c.pump()                       # snapshot frame
board = c.replicas["s1"]               # {"tasks": [...], "count": 2, "open": 1}

aid = c.call("create", {"title": "Ship it"})
while aid not in c.results:
    c.pump()                           # diff (patch applied to replica), then ack
print(c.results[aid])                  # {"task": {"id": "t3", ...}}
print(c.replicas["s1"]["count"])       # 3 — no refetch

# Offline queue + resume:
c.disconnect()
queued = c.call("toggle", {"id": "t2"})   # queued in c.outbox, key fixed now
resumed = c.connect()                     # hello w/ sessionId+lastSeq+resumeToken
print("resumed:", resumed)                # True if replay buffer covers the gap
while queued not in c.results:
    c.pump()                              # replayed frames, then diff + ack
```

Operation by operation, raw frame vs the SDK:

| Operation | Raw (above) | SDK (`restless_client`) |
|---|---|---|
| Connect/auth | `c.connect()` sends `{"type":"hello","protocol":1,"token":…,"capabilities":{}}` | `RestlessClient(url, token=…)` + `client.connect()` → `resumed` |
| Subscribe | `c.subscribe("s1", "tasks", {})` | `client.live("tasks", {}, render)` |
| Snapshot/diff | `c.pump()` applies `snapshot`/`diff` to `c.replicas["s1"]` | callback receives each new replica |
| Action | `aid = c.call("create", {...})`, result in `c.results[aid]` | `client.call("create", {...}, timeout=5)` (blocking; `wait=False` → `Future`) |
| Offline queue | `call()` while disconnected appends to `c.outbox` | built in |
| Resume | `connect()` re-hellos with `sessionId`/`lastSeq`/`resumeToken` | built in |

`pump()` processes one frame; in a real app run it in a thread (or adapt
the socket reads to `asyncio` — the frame logic does not change).

## Testing

Patch logic is pure; test it without a server:

```python
from restless_raw import apply_patch

def test_apply_patch():
    doc = {"tasks": [{"id": "t1", "done": False}], "count": 1}
    patch = [{"op": "set", "path": ["tasks", 0, "done"], "value": True},
             {"op": "splice", "path": ["tasks"], "index": 1,
              "deleteCount": 0, "items": [{"id": "t2", "done": False}]},
             {"op": "set", "path": ["count"], "value": 2}]
    out = apply_patch(doc, patch)
    assert out["tasks"][1]["id"] == "t2" and out["count"] == 2
    assert doc["count"] == 1          # input not mutated
```

Then script the task-board flow above against a running server and
assert on the replica, on `resumed is True` after a drop, and on
idempotency: send the same action frame twice with one
`idempotencyKey` and check the board gains one task while both acks
carry the same result. The conformance vectors in `conformance/vectors/` test **servers**
over raw frames — there is no client target in that harness — so a
Python client is verified by E2E against the reference server instead
(as the SDK is); feed the vectors' patch cases to `apply_patch` for
the cross-language patch contract.

## Pitfalls

- **WebSocket framing is on you** in the stdlib version: client frames
  must be masked (the `_WS` class does this), server `ping` frames must
  be answered with `pong` echoing the payload (also handled), and a
  message may arrive fragmented (handled by reassembly). If you write
  your own transport, these three are where it breaks.
- **`wss://`**: the snippet wraps the socket with
  `ssl.create_default_context()`; that path is code-reviewed but was
  verified over plain `ws://` on loopback. Keep certificate
  verification on — the token is a bearer secret.
- **Diff before ack:** the diff caused by your action can arrive before
  its `ack`. Wait for both (replica state *and* `c.results`), not just
  the ack, before asserting on the board.
- **Do not advance `lastSeq` to `welcome.seq`** on a resumed session:
  replay frames arrive *after* welcome, and `welcome.seq` is not proof
  they were applied. The client above advances `last_seq` only as
  frames are applied.
- **A snapshot can replace your replica at any time** (fresh session,
  bulk-change substitution if you ever opt into it). Handle `snapshot`
  for an existing subscription id, not just the first one.
- **Idempotency keys:** one per logical action, generated when the
  action is first queued, reused verbatim on every retry/flush.
  Regenerating on flush defeats the dedupe; reusing across different
  actions returns the first action's result.
- **Numbers:** JSON numbers decode to `int`/`float`; path indices are
  `int`. If your server emits large integers (>2^53) in live state,
  they will lose precision in some clients — keep ids as strings.
- **Blocking reads:** `pump()` blocks up to its timeout. Do not call it
  on a UI/event-loop thread.
