# Restless in Java

> **Verification status:** the Java snippets in this doc are
> **illustrative — written against the documented APIs below and the
> wire protocol, but not compiled or run** (no JDK in the authoring
> environment). Compile-check in your own project and expect to fix
> small API drift. The Python, Go, and TypeScript snippets in this
> directory *were* executed against a live server.

## How to add it today

There is **no Java SDK yet**. The roadmap coordinates are
`dev.geltraxgt:restless-client` on Maven Central — proposed, **not
published**; adding them today will not resolve:

```xml
<!-- ROADMAP — not published, will not resolve today:
<dependency>
  <groupId>dev.geltraxgt</groupId>
  <artifactId>restless-client</artifactId>
  <version>0.1.0</version>
</dependency> -->
```

What works today is raw frames. Java 11+ has a WebSocket client in the
standard library (`java.net.http.WebSocket`) — no dependency needed for
transport. JSON is not in the standard library; Jackson databind is the
usual choice (Gson or org.json work the same way for frame handling):

```xml
<dependency>
  <groupId>com.fasterxml.jackson.core</groupId>
  <artifactId>jackson-databind</artifactId>
  <version>2.17.2</version>
</dependency>
```

```java
// Planned SDK syntax (roadmap, does not exist yet — will not compile):
//   var client = RestlessClient.connect(URI.create("wss://example.com/restless"), token);
//   client.live("tasks", Map.of(), board -> render(board));
//   var ack = client.call("create", Map.of("title", "Ship it")).join();
```

## Patch application

Diffs are `set` / `delete` / `splice` ops with a `path` array of
strings (object keys) and numbers (array indices), applied to a Jackson
`JsonNode` tree:

```java
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

static JsonNode navigate(JsonNode root, JsonNode path, int upto) {
    JsonNode cur = root;
    for (int i = 0; i < upto; i++) {
        JsonNode seg = path.get(i);
        cur = seg.isTextual() ? cur.get(seg.asText()) : cur.get(seg.asInt());
    }
    return cur;
}

/** Apply Restless patch ops in order; returns the (possibly new) root. */
static JsonNode applyPatch(JsonNode doc, JsonNode patch) {
    JsonNode root = doc.deepCopy();
    for (JsonNode op : patch) {
        JsonNode path = op.get("path");
        switch (op.get("op").asText()) {
            case "set" -> {
                if (path.isEmpty()) { root = op.get("value").deepCopy(); break; }
                JsonNode parent = navigate(root, path, path.size() - 1);
                JsonNode key = path.get(path.size() - 1);
                if (parent.isObject()) {
                    ((ObjectNode) parent).set(key.asText(), op.get("value").deepCopy());
                } else {
                    ArrayNode arr = (ArrayNode) parent;
                    int i = key.asInt();
                    if (i == arr.size()) arr.add(op.get("value").deepCopy()); // append
                    else arr.set(i, op.get("value").deepCopy());
                }
            }
            case "delete" -> {
                JsonNode parent = navigate(root, path, path.size() - 1);
                JsonNode key = path.get(path.size() - 1);
                if (parent.isObject()) ((ObjectNode) parent).remove(key.asText());
                else ((ArrayNode) parent).remove(key.asInt());
            }
            case "splice" -> {
                ArrayNode target = (ArrayNode) navigate(root, path, path.size());
                int index = op.get("index").asInt();
                int deleteCount = op.get("deleteCount").asInt();
                for (int i = 0; i < deleteCount; i++) target.remove(index);
                int at = index;
                for (JsonNode item : op.get("items")) {
                    target.insert(at++, item.deepCopy());
                }
            }
            default -> throw new IllegalArgumentException(
                    "unknown patch op " + op.get("op").asText());
        }
    }
    return root;
}
```

## Client (raw frames)

`java.net.http.WebSocket` is listener-based: `onText` may deliver a
message in **parts** (`last == false`), so accumulate until `last`.
The client below funnels complete frames into a blocking queue so the
rest of the code can `pump()` one frame at a time, like the other
language docs. `capabilities: {}` in hello is deliberate: an extended
hello (welcome carries a `resumeToken`) that opts into nothing — no
`batch` or `compressed` frames, so the shapes handled here are the
whole protocol.

```java
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.util.*;
import java.util.concurrent.*;

public class RestlessRaw {
    private static final ObjectMapper JSON = new ObjectMapper();

    private final String url;
    private final String token;
    private WebSocket ws;
    private final BlockingQueue<JsonNode> inbox = new LinkedBlockingQueue<>();
    private String sessionId;
    private String resumeToken;
    private long lastSeq = 0;
    final Map<String, JsonNode> replicas = new HashMap<>();      // sub id -> value
    private final Map<String, ObjectNode> subscriptions = new HashMap<>();
    private final List<ObjectNode> outbox = new ArrayList<>();   // queued offline
    final Map<String, JsonNode> results = new HashMap<>();       // action id -> ack/error

    public RestlessRaw(String url, String token) {
        this.url = url;
        this.token = token;
    }

    private void send(JsonNode frame) throws Exception {
        ws.sendText(JSON.writeValueAsString(frame), true).join();
    }

    /** Dial + hello. Returns `resumed` from the welcome frame. */
    public boolean connect() throws Exception {
        StringBuilder partial = new StringBuilder();
        ws = HttpClient.newHttpClient().newWebSocketBuilder()
            .buildAsync(URI.create(url), new WebSocket.Listener() {
                @Override
                public CompletionStage<?> onText(WebSocket webSocket,
                                                 CharSequence data, boolean last) {
                    partial.append(data);
                    if (last) {
                        try {
                            inbox.put(JSON.readTree(partial.toString()));
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                        partial.setLength(0);
                    }
                    webSocket.request(1);   // flow control: ask for next message
                    return null;
                }
            }).join();

        ObjectNode hello = JSON.createObjectNode()
            .put("type", "hello").put("protocol", 1).put("token", token);
        hello.set("capabilities", JSON.createObjectNode());
        if (sessionId != null) {           // resume attempt; server decides
            hello.put("sessionId", sessionId)
                 .put("lastSeq", lastSeq)
                 .put("resumeToken", resumeToken);
        }
        send(hello);
        JsonNode welcome = inbox.take();
        if (welcome.get("type").asText().equals("error")) {
            throw new IllegalStateException(
                welcome.get("code").asText() + ": " + welcome.get("message").asText());
        }
        sessionId = welcome.get("sessionId").asText();
        if (welcome.hasNonNull("resumeToken")) {
            resumeToken = welcome.get("resumeToken").asText();
        }
        boolean resumed = welcome.get("resumed").asBoolean();
        if (!resumed) {
            // Subscriptions did not survive; re-subscribe for fresh snapshots.
            lastSeq = welcome.get("seq").asLong();
            for (ObjectNode sub : subscriptions.values()) send(sub);
        }
        // On resumed=true the missed frames replay right after welcome;
        // pump() applies them in seq order.
        for (ObjectNode queued : outbox) send(queued);  // keys unchanged
        outbox.clear();
        return resumed;
    }

    public void subscribe(String id, String query, ObjectNode args) throws Exception {
        ObjectNode frame = JSON.createObjectNode()
            .put("type", "subscribe").put("id", id).put("query", query);
        frame.set("args", args);
        subscriptions.put(id, frame);
        if (ws != null) send(frame);
    }

    /** Queue/send an action; returns its id. Ack/error lands in results. */
    public String call(String name, ObjectNode args) throws Exception {
        String id = "a-" + UUID.randomUUID().toString().substring(0, 8);
        ObjectNode frame = JSON.createObjectNode()
            .put("type", "action").put("id", id).put("name", name)
            // One key per logical action, stable across retries/flush.
            .put("idempotencyKey", UUID.randomUUID().toString());
        frame.set("args", args);
        if (ws != null) send(frame);
        else outbox.add(frame);            // offline queue
        return id;
    }

    public void disconnect() {
        if (ws != null) ws.abort();
        ws = null;
    }

    /** Read and apply one frame. */
    public JsonNode pump() throws Exception {
        JsonNode frame = inbox.take();
        String type = frame.get("type").asText();
        if (!type.equals("welcome") && frame.has("seq")) {
            // Advance only as frames are applied: welcome.seq is not
            // proof the replay after it was applied.
            lastSeq = Math.max(lastSeq, frame.get("seq").asLong());
        }
        switch (type) {
            case "snapshot" -> // also replaces a replica wholesale, any time
                replicas.put(frame.get("id").asText(), frame.get("data"));
            case "diff" -> {
                String id = frame.get("id").asText();
                replicas.put(id, applyPatch(replicas.get(id), frame.get("patch")));
            }
            case "ack" ->
                results.put(frame.get("id").asText(), frame.get("result"));
            case "error" -> {
                if (frame.hasNonNull("id")) {
                    results.put(frame.get("id").asText(), frame);
                }
            }
            default -> { /* pong etc.: nothing to do */ }
        }
        return frame;
    }

    public static void main(String[] args) throws Exception {
        // Task-board server from node-typescript.md, or `npm run demo`.
        RestlessRaw c = new RestlessRaw("ws://127.0.0.1:4731/restless", "demo");
        System.out.println("resumed: " + c.connect());
        c.subscribe("s1", "tasks", JSON.createObjectNode());
        c.pump(); // snapshot
        System.out.println("board: " + c.replicas.get("s1"));

        String id = c.call("create",
            JSON.createObjectNode().put("title", "From Java"));
        while (!c.results.containsKey(id)) c.pump(); // diff may precede ack
        System.out.println("ack: " + c.results.get(id));
        System.out.println("board: " + c.replicas.get("s1"));

        // Offline queue + resume.
        c.disconnect();
        String queued = c.call("toggle",
            JSON.createObjectNode().put("id", "t2"));
        System.out.println("resumed: " + c.connect());
        while (!c.results.containsKey(queued)) c.pump();
        System.out.println("board: " + c.replicas.get("s1"));
    }
}
```

(`applyPatch`/`navigate` from the previous section go in the same file.)

## Operation by operation

| Operation | Today (raw, above) | Planned SDK (roadmap) |
|---|---|---|
| Connect/auth | `c.connect()` sends hello with token + `capabilities: {}` | `RestlessClient.connect(uri, token)` |
| Subscribe | `c.subscribe("s1", "tasks", args)` | `client.live("tasks", args, cb)` |
| Snapshot/diff | `c.pump()` applies to `c.replicas.get("s1")` | callback receives each new replica |
| Action | `id = c.call("create", args)`, result in `c.results` | `client.call("create", args)` → future |
| Offline queue | `call()` while disconnected appends to `outbox` | built in |
| Resume | `connect()` re-hellos with `sessionId`/`lastSeq`/`resumeToken` | built in |

## Testing

Patch logic is pure; test it without a server (JUnit shown, any
framework works):

```java
@Test
void applyPatchSetSplice() throws Exception {
    JsonNode doc = JSON.readTree(
        "{\"tasks\":[{\"id\":\"t1\",\"done\":false}],\"count\":1}");
    JsonNode patch = JSON.readTree("""
        [{"op":"set","path":["tasks",0,"done"],"value":true},
         {"op":"splice","path":["tasks"],"index":1,"deleteCount":0,
          "items":[{"id":"t2","done":false}]},
         {"op":"set","path":["count"],"value":2}]""");
    JsonNode out = applyPatch(doc, patch);
    assertEquals(2, out.get("count").asInt());
    assertEquals("t2", out.get("tasks").get(1).get("id").asText());
    assertEquals(1, doc.get("count").asInt()); // input not mutated
}
```

Then script the task-board flow (`main()` above) against a running
server and assert on the replica, on `resumed == true` after a drop,
and on idempotency: send the same action frame twice with one
`idempotencyKey`; the board gains one task and both acks carry the same
result. When the conformance vectors land (PR #35, not on `main` yet),
feed their patch cases to `applyPatch` and their frame cases to your
parser — that is the cross-language contract.

## Pitfalls

- **`onText` partial messages:** a large snapshot can arrive in parts
  (`last == false`). Accumulate until `last` before parsing, as above,
  or big boards will throw JSON parse errors that small ones don't.
- **Flow control:** the JDK listener only delivers the next message
  after `webSocket.request(1)`. Forget it and you receive exactly one
  frame, then silence. (The builder requests the first message for
  you.)
- **Jackson nodes are mutable:** `applyPatch` deep-copies before
  mutating so a replica you handed to UI code does not change under
  it. If you skip the copy for performance, document that replicas are
  live views.
- **Path indices are JSON numbers:** `seg.isTextual()` distinguishes
  object keys from array indices; `set` at index `size()` means
  append, empty `path` replaces the root.
- **Diff before ack:** wait for replica state *and* the ack.
- **Do not advance `lastSeq` to `welcome.seq`** on a resumed session:
  replay frames arrive *after* welcome. Advance only as frames apply.
- **A snapshot can replace your replica at any time.** Handle
  `snapshot` for an existing subscription id, not just the first one.
- **Idempotency keys:** one per logical action, generated when first
  queued, reused verbatim on flush/retry.
- **Threading:** listener callbacks run on `HttpClient` threads; the
  queue above keeps frame application on your thread. Do not block in
  `onText` itself.
- **`wss://`** uses the JDK trust store by default. Keep verification
  on — the token is a bearer secret. Android note: `java.net.http` is
  not available there; use OkHttp's WebSocket instead, same frames.
