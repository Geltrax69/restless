# Restless in Rust

> **Verification status:** the Rust snippets in this doc are
> **illustrative — written against the documented APIs below and the
> wire protocol, but not compiled or run** (no Rust toolchain in the
> authoring environment). Compile-check in your own project and expect
> to fix small API drift. The Python, Go, and TypeScript snippets in
> this directory *were* executed against a live server.

## How to add it today

There is **no Rust SDK yet**. The roadmap coordinate is a
`restless-client` crate on crates.io — a proposed name, **not
published**; adding it to `Cargo.toml` today will not resolve:

```toml
# ROADMAP — not published, will not resolve today:
# restless-client = "0.1"
```

What works today is raw frames over the ecosystem's usual WebSocket
client, `tokio-tungstenite`, with `serde_json::Value` for frames:

```toml
[dependencies]
tokio = { version = "1", features = ["full"] }
# rustls feature is what makes wss:// work; plain ws:// needs no TLS.
tokio-tungstenite = { version = "0.26", features = ["rustls-tls-webpki-roots"] }
futures-util = "0.3"
serde_json = "1"
uuid = { version = "1", features = ["v4"] }
```

```rust
// Planned SDK syntax (roadmap, does not exist yet — will not compile):
//   let client = restless_client::Client::connect(url, token).await?;
//   client.live("tasks", json!({}), |board| render(board)).await;
//   let ack = client.call("create", json!({"title": "Ship it"})).await?;
```

## Patch application

Diffs are `set` / `delete` / `splice` ops with a `path` array of
strings (object keys) and numbers (array indices). With
`serde_json::Value` this is a small pure function:

```rust
use serde_json::Value;

fn navigate<'a>(mut cur: &'a mut Value, path: &[Value]) -> &'a mut Value {
    for seg in path {
        cur = match (cur, seg) {
            (Value::Object(map), Value::String(key)) => &mut map[key],
            (Value::Array(items), Value::Number(i)) => {
                &mut items[i.as_u64().expect("path index") as usize]
            }
            _ => panic!("patch path descends into a non-container"),
        };
    }
    cur
}

/// Apply Restless patch ops in order, mutating `doc` in place.
fn apply_patch(doc: &mut Value, patch: &[Value]) {
    for op in patch {
        let path = op["path"].as_array().expect("op.path");
        match op["op"].as_str().expect("op.op") {
            "set" if path.is_empty() => *doc = op["value"].clone(),
            "set" => {
                let (key, parent_path) = path.split_last().unwrap();
                let parent = navigate(doc, parent_path);
                match (parent, key) {
                    (Value::Object(map), Value::String(k)) => {
                        map.insert(k.clone(), op["value"].clone());
                    }
                    (Value::Array(items), Value::Number(i)) => {
                        let i = i.as_u64().unwrap() as usize;
                        if i == items.len() {
                            items.push(op["value"].clone()); // set at len == append
                        } else {
                            items[i] = op["value"].clone();
                        }
                    }
                    _ => panic!("set parent is not a container"),
                }
            }
            "delete" => {
                let (key, parent_path) = path.split_last().unwrap();
                let parent = navigate(doc, parent_path);
                match (parent, key) {
                    (Value::Object(map), Value::String(k)) => {
                        map.remove(k);
                    }
                    (Value::Array(items), Value::Number(i)) => {
                        items.remove(i.as_u64().unwrap() as usize);
                    }
                    _ => panic!("delete parent is not a container"),
                }
            }
            "splice" => {
                let target = navigate(doc, path);
                let items = target.as_array_mut().expect("splice target is an array");
                let index = op["index"].as_u64().unwrap() as usize;
                let delete_count = op["deleteCount"].as_u64().unwrap() as usize;
                let new_items = op["items"].as_array().unwrap().clone();
                items.splice(index..index + delete_count, new_items);
            }
            other => panic!("unknown patch op {other}"),
        }
    }
}
```

## Client (raw frames)

Connect/auth, subscribe, snapshot+diff replica, actions with an offline
outbox, resume. `capabilities: {}` in hello is deliberate: an extended
hello (welcome carries a `resumeToken`) that opts into nothing — no
`batch` or `compressed` frames, so the shapes handled here are the
whole protocol.

```rust
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::collections::HashMap;
use tokio::net::TcpStream;
use tokio_tungstenite::{connect_async, tungstenite::Message, MaybeTlsStream, WebSocketStream};

type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;
type BoxError = Box<dyn std::error::Error>;

struct Client {
    url: String,
    token: String,
    ws: Option<Ws>,
    session_id: Option<String>,
    resume_token: Option<String>,
    last_seq: u64,
    replicas: HashMap<String, Value>,     // subscription id -> current value
    subscriptions: HashMap<String, Value>, // id -> subscribe frame
    outbox: Vec<Value>,                    // action frames queued offline
    results: HashMap<String, Value>,       // action id -> ack result / error
}

impl Client {
    fn new(url: &str, token: &str) -> Self {
        Self {
            url: url.into(), token: token.into(), ws: None,
            session_id: None, resume_token: None, last_seq: 0,
            replicas: HashMap::new(), subscriptions: HashMap::new(),
            outbox: Vec::new(), results: HashMap::new(),
        }
    }

    async fn send(&mut self, frame: &Value) -> Result<(), BoxError> {
        self.ws.as_mut().expect("connected")
            .send(Message::Text(frame.to_string().into())).await?;
        Ok(())
    }

    async fn recv(&mut self) -> Result<Value, BoxError> {
        loop {
            match self.ws.as_mut().expect("connected").next().await {
                Some(Ok(Message::Text(text))) => return Ok(serde_json::from_str(&text)?),
                Some(Ok(Message::Ping(payload))) => {
                    self.ws.as_mut().unwrap().send(Message::Pong(payload)).await?;
                }
                Some(Ok(Message::Close(_))) | None => {
                    return Err("socket closed".into());
                }
                Some(Ok(_)) => {} // binary/pong: not part of the protocol
                Some(Err(e)) => return Err(Box::new(e)),
            }
        }
    }

    /// Dial + hello. Returns `resumed` from the welcome frame.
    async fn connect(&mut self) -> Result<bool, BoxError> {
        let (ws, _) = connect_async(&self.url).await?;
        self.ws = Some(ws);
        let mut hello = json!({
            "type": "hello", "protocol": 1,
            "token": self.token, "capabilities": {},
        });
        if let Some(session_id) = &self.session_id {
            // Resume attempt; the server decides.
            hello["sessionId"] = json!(session_id);
            hello["lastSeq"] = json!(self.last_seq);
            hello["resumeToken"] = json!(self.resume_token);
        }
        self.send(&hello).await?;
        let welcome = self.recv().await?;
        if welcome["type"] == "error" {
            return Err(format!("{}: {}", welcome["code"], welcome["message"]).into());
        }
        self.session_id = welcome["sessionId"].as_str().map(str::to_owned);
        if let Some(tok) = welcome["resumeToken"].as_str() {
            self.resume_token = Some(tok.to_owned());
        }
        let resumed = welcome["resumed"].as_bool().unwrap_or(false);
        if !resumed {
            // Subscriptions did not survive; re-subscribe for fresh snapshots.
            self.last_seq = welcome["seq"].as_u64().unwrap_or(0);
            let subs: Vec<Value> = self.subscriptions.values().cloned().collect();
            for sub in &subs {
                self.send(sub).await?;
            }
        }
        // On resumed=true the missed frames replay right after welcome;
        // pump() applies them in seq order.
        let queued = std::mem::take(&mut self.outbox);
        for frame in &queued {
            self.send(frame).await?; // flush offline queue, keys unchanged
        }
        Ok(resumed)
    }

    async fn subscribe(&mut self, id: &str, query: &str, args: Value)
        -> Result<(), BoxError>
    {
        let frame = json!({"type": "subscribe", "id": id, "query": query, "args": args});
        self.subscriptions.insert(id.into(), frame.clone());
        if self.ws.is_some() {
            self.send(&frame).await?;
        }
        Ok(())
    }

    /// Queue/send an action; returns its id. The ack result (or error
    /// frame) lands in `results[id]` when pump() reads it.
    async fn call(&mut self, name: &str, args: Value) -> Result<String, BoxError> {
        let id = format!("a-{}", &uuid::Uuid::new_v4().simple().to_string()[..8]);
        let frame = json!({
            "type": "action", "id": id, "name": name, "args": args,
            // One key per logical action, stable across retries/flush.
            "idempotencyKey": uuid::Uuid::new_v4().to_string(),
        });
        if self.ws.is_some() {
            self.send(&frame).await?;
        } else {
            self.outbox.push(frame); // offline queue
        }
        Ok(id)
    }

    fn disconnect(&mut self) {
        self.ws = None; // dropping the stream closes the socket
    }

    /// Read and apply one frame.
    async fn pump(&mut self) -> Result<Value, BoxError> {
        let frame = self.recv().await?;
        if frame["type"] != "welcome" {
            if let Some(seq) = frame["seq"].as_u64() {
                // Advance only as frames are applied: welcome.seq is
                // not proof the replay after it was applied.
                self.last_seq = self.last_seq.max(seq);
            }
        }
        match frame["type"].as_str() {
            Some("snapshot") => {
                // Also replaces a replica wholesale, any time.
                self.replicas.insert(
                    frame["id"].as_str().unwrap().into(), frame["data"].clone());
            }
            Some("diff") => {
                let id = frame["id"].as_str().unwrap();
                let patch = frame["patch"].as_array().unwrap().clone();
                let replica = self.replicas.get_mut(id).expect("diff before snapshot");
                apply_patch(replica, &patch);
            }
            Some("ack") => {
                self.results.insert(
                    frame["id"].as_str().unwrap().into(), frame["result"].clone());
            }
            Some("error") => {
                if let Some(id) = frame["id"].as_str() {
                    self.results.insert(id.into(), frame.clone());
                }
            }
            _ => {}
        }
        Ok(frame)
    }
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    // Task-board server from node-typescript.md, or `npm run demo`.
    let mut c = Client::new("ws://127.0.0.1:4731/restless", "demo");
    println!("resumed: {}", c.connect().await?);
    c.subscribe("s1", "tasks", json!({})).await?;
    c.pump().await?; // snapshot
    println!("board: {}", c.replicas["s1"]);

    let id = c.call("create", json!({"title": "From Rust"})).await?;
    while !c.results.contains_key(&id) {
        c.pump().await?; // diff may arrive before the ack
    }
    println!("ack: {} board: {}", c.results[&id], c.replicas["s1"]);

    // Offline queue + resume.
    c.disconnect();
    let queued = c.call("toggle", json!({"id": "t2"})).await?;
    println!("resumed: {}", c.connect().await?);
    while !c.results.contains_key(&queued) {
        c.pump().await?;
    }
    println!("board: {}", c.replicas["s1"]);
    Ok(())
}
```

## Operation by operation

| Operation | Today (raw, above) | Planned SDK (roadmap) |
|---|---|---|
| Connect/auth | `c.connect()` sends hello with token + `capabilities: {}` | `Client::connect(url, token)` |
| Subscribe | `c.subscribe("s1", "tasks", json!({}))` | `client.live("tasks", args, cb)` |
| Snapshot/diff | `c.pump()` applies to `c.replicas["s1"]` | callback / stream of replicas |
| Action | `id = c.call("create", …)`, result in `c.results[id]` | `client.call("create", …).await` |
| Offline queue | `call()` while disconnected pushes to `c.outbox` | built in |
| Resume | `connect()` re-hellos with `sessionId`/`lastSeq`/`resumeToken` | built in |

## Testing

Patch logic is pure; test it without a server:

```rust
#[test]
fn apply_patch_set_splice() {
    let mut doc = json!({"tasks": [{"id": "t1", "done": false}], "count": 1});
    let patch = json!([
        {"op": "set", "path": ["tasks", 0, "done"], "value": true},
        {"op": "splice", "path": ["tasks"], "index": 1, "deleteCount": 0,
         "items": [{"id": "t2", "done": false}]},
        {"op": "set", "path": ["count"], "value": 2},
    ]);
    apply_patch(&mut doc, patch.as_array().unwrap());
    assert_eq!(doc["count"], 2);
    assert_eq!(doc["tasks"][1]["id"], "t2");
}
```

Then script the task-board flow (`main()` above) against a running
server and assert on the replica, on `resumed == true` after a drop,
and on idempotency: send the same action frame twice with one
`idempotencyKey`; the board gains one task and both acks carry the same
result. When the conformance vectors land (PR #35, not on `main` yet),
feed their patch cases to `apply_patch` and their frame cases to your
parser — that is the cross-language contract.

## Pitfalls

- **`Value` indexing panics / returns `Null`:** `frame["patch"]` on a
  missing key yields `Value::Null`, and `.as_array().unwrap()` then
  panics. The snippet unwraps for brevity; production code should
  return a `Result` from frame handling and treat a malformed frame as
  a protocol error, not a crash.
- **Path indices are JSON numbers:** read them with `as_u64()`, and
  remember `set` at index `len(array)` means append, empty `path`
  replaces the root.
- **Diff before ack:** wait for replica state *and* the ack.
- **Do not advance `last_seq` to `welcome.seq`** on a resumed session:
  replay frames arrive *after* welcome. Advance only as frames apply.
- **A snapshot can replace your replica at any time.** Handle
  `snapshot` for an existing subscription id, not just the first one.
- **Idempotency keys:** one per logical action, generated when first
  queued, reused verbatim on flush/retry.
- **Borrow checker vs. replica map:** clone the patch (or the frame)
  before mutably borrowing the replica, as `pump()` does — applying a
  patch borrowed from the same map entry will not compile.
- **`wss://` needs a TLS feature** on tokio-tungstenite
  (`rustls-tls-webpki-roots` above, or a native-tls variant); without
  it, `wss://` URLs fail at connect time. Keep verification on — the
  token is a bearer secret.
- **Backpressure:** if your pump loop is slower than the diff rate,
  the server coalesces diffs per subscription (latest state wins).
  That is by design for state; must-not-drop events belong inside the
  state or in a real queue.
