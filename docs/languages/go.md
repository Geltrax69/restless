# Restless in Go

## How to add it today

There **is** a Go SDK now: [GeltraxGT/restless-go](https://github.com/GeltraxGT/restless-go),
implemented from `SPEC.md` + this page alone (the stranger test — not
ported from the TypeScript client) and proven end-to-end against the
reference Node demo server in its CI (subscribe, live diffs from
another client, action roundtrip, disconnect resume, offline flush
exactly-once).

```bash
go get github.com/GeltraxGT/restless-go
```

One dependency, [coder/websocket](https://github.com/coder/websocket)
(the standard library has no WebSocket client); JSON is
`encoding/json`. Executed example (demo server: `npm run demo`,
token `demo`; full runnable version:
`go run github.com/GeltraxGT/restless-go/cmd/restless-demo@latest`):

```go
client := restless.NewClient("ws://127.0.0.1:4731/restless",
	restless.WithToken("demo"))
defer client.Close()

// Register before Connect: subscriptions piggyback in hello.
sub, err := client.Live("tasks", nil, func(board any) {
	fmt.Println("board:", board)
})
if err := client.Connect(ctx); err != nil {
	log.Fatal(err)
}
_ = sub // or range over sub.Updates(); sub.Value() reads the replica

ack, err := client.Call(ctx, "create", map[string]any{"title": "Ship it"})
// Call queues in the offline outbox first (idempotency key stable
// across reconnects); ctx cancels the wait, not the queued action.
```

API: `Live` (callback + `Updates()` channel + `Value()`), `Call`,
`Ping`, `Disconnect`/`Connect` (resume; `Resumed()`), `Close`,
`*restless.Error` with protocol `Code`, exported pure `ApplyPatch`.
Auto-reconnect with backoff by default; pre-welcome
`unauthorized`/`version` is fatal. It offers `piggyback` capability
only (no batch/compressed negotiation; both still decoded if sent).
Limits: no optimistic overlay / HTTP bootstrap / edge boot yet,
outbox in-memory only.

Stranger-test result: **no blocking spec gaps** — the client passed
E2E against the reference server on first run. Minor clarifications
worth knowing: subscription errors from a piggybacked hello arrive in
`welcome.subscriptionErrors` (surface them, they don't fail hello);
generate a unique `ping.t` per ping and match the pong by exact
equality; `args: null` is accepted and becomes `{}` server-side.

Raw frames remain a supported path — the complete minimal client
below is what the SDK wraps.

## The whole client (raw frames)

`main.go` below is complete and runnable against the task-board server
from [node-typescript.md](node-typescript.md) (or `npm run demo` — same
`tasks`/`create`/`toggle` shapes, token `demo`). It implements
connect/auth, subscribe, snapshot+diff replica, actions with an offline
outbox, and resume. `capabilities: {}` in hello is deliberate: an
extended hello (welcome carries a `resumeToken`) that opts into
nothing — no `batch` or `compressed` frames, so the shapes handled here
are the whole protocol.

```go
// Minimal Restless protocol v1 client in Go, raw frames (see SPEC.md).
// go get github.com/gorilla/websocket   // the standard library has no
// WebSocket client; gorilla/websocket is the usual choice.
package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"

	"github.com/gorilla/websocket"
)

type frame = map[string]any

// applyPatch applies set/delete/splice ops and returns the new document.
// JSON numbers decode as float64, so path indices arrive as float64.
func applyPatch(doc any, patch []any) any {
	root := doc
	for _, raw := range patch {
		op := raw.(frame)
		path := op["path"].([]any)
		switch op["op"] {
		case "set":
			if len(path) == 0 {
				root = op["value"]
				continue
			}
			parent := navigate(root, path[:len(path)-1])
			switch p := parent.(type) {
			case map[string]any:
				p[path[len(path)-1].(string)] = op["value"]
			case []any:
				i := int(path[len(path)-1].(float64))
				if i == len(p) { // set at len == append (protocol allows it)
					root = replaceAt(root, path[:len(path)-1], append(p, op["value"]))
				} else {
					p[i] = op["value"]
				}
			}
		case "delete":
			parent := navigate(root, path[:len(path)-1])
			switch p := parent.(type) {
			case map[string]any:
				delete(p, path[len(path)-1].(string))
			case []any: // splice the element out, shifting the rest
				i := int(path[len(path)-1].(float64))
				root = replaceAt(root, path[:len(path)-1],
					append(p[:i:i], p[i+1:]...))
			}
		case "splice":
			target := navigate(root, path).([]any)
			i := int(op["index"].(float64))
			del := int(op["deleteCount"].(float64))
			items := op["items"].([]any)
			next := make([]any, 0, len(target)-del+len(items))
			next = append(next, target[:i]...)
			next = append(next, items...)
			next = append(next, target[i+del:]...)
			root = replaceAt(root, path, next)
		}
	}
	return root
}

func navigate(root any, path []any) any {
	cur := root
	for _, seg := range path {
		switch c := cur.(type) {
		case map[string]any:
			cur = c[seg.(string)]
		case []any:
			cur = c[int(seg.(float64))]
		}
	}
	return cur
}

// replaceAt returns root with the value at path replaced (slices are
// values in Go, so a spliced/deleted array must be written back).
func replaceAt(root any, path []any, value any) any {
	if len(path) == 0 {
		return value
	}
	parent := navigate(root, path[:len(path)-1])
	switch p := parent.(type) {
	case map[string]any:
		p[path[len(path)-1].(string)] = value
	case []any:
		p[int(path[len(path)-1].(float64))] = value
	}
	return root
}

type client struct {
	url, token  string
	conn        *websocket.Conn
	sessionID   string
	resumeToken string
	lastSeq     float64
	replicas    map[string]any
	subs        map[string]frame // id -> subscribe frame (for re-subscribe)
	outbox      []frame          // actions queued while offline
	results     map[string]any   // action id -> ack result / error frame
}

func newClient(url, token string) *client {
	return &client{url: url, token: token,
		replicas: map[string]any{}, subs: map[string]frame{},
		results: map[string]any{}}
}

func (c *client) send(f frame) error { return c.conn.WriteJSON(f) }

// connect dials and sends hello. capabilities:{} is an extended hello
// (welcome carries a resumeToken) that opts into nothing: no batch or
// compressed frames, so plain frame shapes are all you must handle.
func (c *client) connect() (resumed bool, err error) {
	c.conn, _, err = websocket.DefaultDialer.Dial(c.url, nil)
	if err != nil {
		return false, err
	}
	hello := frame{"type": "hello", "protocol": 1,
		"token": c.token, "capabilities": frame{}}
	if c.sessionID != "" { // resume attempt; the server decides
		hello["sessionId"] = c.sessionID
		hello["lastSeq"] = c.lastSeq
		hello["resumeToken"] = c.resumeToken
	}
	if err := c.send(hello); err != nil {
		return false, err
	}
	var welcome frame
	if err := c.conn.ReadJSON(&welcome); err != nil {
		return false, err
	}
	if welcome["type"] == "error" {
		return false, fmt.Errorf("%v: %v", welcome["code"], welcome["message"])
	}
	c.sessionID = welcome["sessionId"].(string)
	if tok, ok := welcome["resumeToken"].(string); ok {
		c.resumeToken = tok
	}
	resumed = welcome["resumed"].(bool)
	if !resumed { // subscriptions did not survive; re-subscribe
		c.lastSeq = welcome["seq"].(float64)
		for _, sub := range c.subs {
			if err := c.send(sub); err != nil {
				return resumed, err
			}
		}
	}
	// On resumed=true the missed frames replay right after welcome;
	// pump() applies them in seq order.
	for _, queued := range c.outbox { // flush offline queue, keys unchanged
		if err := c.send(queued); err != nil {
			return resumed, err
		}
	}
	c.outbox = nil
	return resumed, nil
}

func (c *client) subscribe(id, query string, args frame) error {
	sub := frame{"type": "subscribe", "id": id, "query": query, "args": args}
	c.subs[id] = sub
	if c.conn != nil {
		return c.send(sub)
	}
	return nil
}

func randomKey() string {
	b := make([]byte, 16)
	rand.Read(b)
	return hex.EncodeToString(b)
}

// call queues/sends an action and returns its id; the ack result (or
// error frame) lands in c.results[id] when pump() reads it.
func (c *client) call(name string, args frame) (string, error) {
	id := "a-" + randomKey()[:8]
	action := frame{"type": "action", "id": id, "name": name, "args": args,
		"idempotencyKey": randomKey()} // stable across retries of this call
	if c.conn == nil {
		c.outbox = append(c.outbox, action) // offline queue
		return id, nil
	}
	return id, c.send(action)
}

func (c *client) disconnect() {
	if c.conn != nil {
		c.conn.Close()
		c.conn = nil
	}
}

// pump reads and applies one frame.
func (c *client) pump() (frame, error) {
	var f frame
	if err := c.conn.ReadJSON(&f); err != nil {
		return nil, err
	}
	if seq, ok := f["seq"].(float64); ok && f["type"] != "welcome" {
		// Advance only as frames are applied: welcome.seq is not
		// proof the replay after it was applied.
		if seq > c.lastSeq {
			c.lastSeq = seq
		}
	}
	switch f["type"] {
	case "snapshot": // also replaces a replica wholesale, any time
		c.replicas[f["id"].(string)] = f["data"]
	case "diff":
		id := f["id"].(string)
		c.replicas[id] = applyPatch(c.replicas[id], f["patch"].([]any))
	case "ack":
		c.results[f["id"].(string)] = f["result"]
	case "error":
		if id, ok := f["id"].(string); ok {
			c.results[id] = f
		}
	}
	return f, nil
}

func main() {
	c := newClient("ws://127.0.0.1:4731/restless", "demo")
	resumed, err := c.connect()
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("welcome resumed:", resumed)
	if err := c.subscribe("s1", "tasks", frame{}); err != nil {
		log.Fatal(err)
	}
	f, err := c.pump() // snapshot
	if err != nil {
		log.Fatal(err)
	}
	board, _ := json.Marshal(c.replicas["s1"])
	fmt.Println("frame:", f["type"], "board:", string(board))

	id, err := c.call("create", frame{"title": "From Go"})
	if err != nil {
		log.Fatal(err)
	}
	for c.results[id] == nil {
		f, err = c.pump() // diff may arrive before the ack
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println("frame:", f["type"])
	}
	board, _ = json.Marshal(c.replicas["s1"])
	fmt.Println("ack:", c.results[id], "board:", string(board))

	// Offline queue + resume.
	c.disconnect()
	queued, _ := c.call("toggle", frame{"id": "t2"})
	fmt.Println("queued offline, outbox:", len(c.outbox))
	resumed, err = c.connect()
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("reconnect resumed:", resumed)
	for c.results[queued] == nil {
		if _, err := c.pump(); err != nil {
			log.Fatal(err)
		}
	}
	board, _ = json.Marshal(c.replicas["s1"])
	fmt.Println("queued ack:", c.results[queued], "board:", string(board))
	fmt.Println("GO E2E PASS")
}
```

## Operation by operation

| Operation | Today (raw, above) | Planned SDK (roadmap) |
|---|---|---|
| Connect/auth | `c.connect()` dials, sends `{"type":"hello","protocol":1,"token":…,"capabilities":{}}`, reads `welcome` | `restless.NewClient(url, WithToken(…))` |
| Subscribe | `c.subscribe("s1", "tasks", frame{})` | `client.Live("tasks", args, cb)` |
| Snapshot/diff | `c.pump()` applies `snapshot`/`diff` to `c.replicas["s1"]` | callback receives each new replica |
| Action | `id, _ := c.call("create", frame{...})`, result in `c.results[id]` | `client.Call(ctx, "create", args)` |
| Offline queue | `call()` with `c.conn == nil` appends to `c.outbox` | built in |
| Resume | `connect()` re-hellos with `sessionId`/`lastSeq`/`resumeToken` | built in |

`pump()` reads one frame; in a real app run it in its own goroutine and
guard `replicas`/`results` with a mutex or channel — gorilla/websocket
allows one concurrent reader and one concurrent writer, so keep all
writes on one goroutine too (or add a write mutex).

## Testing

Patch logic is pure; test it without a server:

```go
func TestApplyPatch(t *testing.T) {
	doc := frame{"tasks": []any{frame{"id": "t1", "done": false}}, "count": float64(1)}
	patch := []any{
		frame{"op": "set", "path": []any{"tasks", float64(0), "done"}, "value": true},
		frame{"op": "splice", "path": []any{"tasks"}, "index": float64(1),
			"deleteCount": float64(0), "items": []any{frame{"id": "t2", "done": false}}},
		frame{"op": "set", "path": []any{"count"}, "value": float64(2)},
	}
	out := applyPatch(doc, patch).(frame)
	if out["count"] != float64(2) || len(out["tasks"].([]any)) != 2 {
		t.Fatalf("unexpected replica: %v", out)
	}
}
```

Then script the task-board flow (`main()` above) against a running
server and assert on the replica, on `resumed == true` after a drop,
and on idempotency: send the same action frame twice with one
`idempotencyKey`; the board gains one task and both acks carry the same
result. The conformance vectors (`conformance/`, 20 raw-WebSocket
server-wire scripts) are the cross-language contract; they test a
server, so a client reuses their patch/frame shapes in unit tests
and proves itself E2E against the reference server, as restless-go
does in CI.

## Pitfalls

- **JSON numbers decode as `float64`** into `any`, including patch path
  indices and `seq`. Convert with `int(seg.(float64))` as above, or
  decode with `json.Decoder.UseNumber()` if you need exact integers.
  Large integers (>2^53) in live state lose precision either way in
  some clients — keep ids as strings.
- **Slices are values:** a `splice`/`delete` on an array produces a new
  slice that must be written back into its parent (`replaceAt` above).
  Mutating the slice header in place silently drops the change — this
  is the classic Go port bug for this protocol.
- **`set` at index `len(array)` means append** (the reference
  `applyPatch` allows it), and an empty `path` replaces the document
  root. Handle both or a conformance vector will find you.
- **Diff before ack:** the diff caused by your action can arrive before
  its `ack`. Wait for replica state *and* the ack, not just the ack.
- **Do not advance `lastSeq` to `welcome.seq`** on a resumed session:
  replay frames arrive *after* welcome. Advance only as frames apply.
- **A snapshot can replace your replica at any time.** Handle
  `snapshot` for an existing subscription id, not just the first one.
- **Idempotency keys:** one per logical action, generated when first
  queued, reused verbatim on flush/retry.
- **Concurrency:** one reader goroutine, writes serialised. The snippet
  is single-goroutine; adding a UI goroutine that calls `call()` while
  `pump()` runs needs a mutex around `conn` writes and the maps.
- **`wss://`** works through gorilla's dialer with the system cert
  pool; keep verification on — the token is a bearer secret.
