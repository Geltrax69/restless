# Restless in C / C++

> **Verification status:** the C++ snippets in this doc are
> **illustrative — written against the documented APIs below and the
> wire protocol, but not compiled or run** (the libraries are not
> installed in the authoring environment). Compile-check in your own
> project and expect to fix small API drift. The Python, Go, and
> TypeScript snippets in this directory *were* executed against a live
> server.

## How to add it today

There is **no C/C++ SDK yet**, and no published CMake/vcpkg/Conan
package. A `restless` package on vcpkg/CMake `find_package` is roadmap;
do not add it to a build today expecting it to resolve:

```cmake
# ROADMAP — not published, will not resolve today:
# find_package(restless CONFIG REQUIRED)
# target_link_libraries(myapp PRIVATE restless::client)
```

What works today is raw frames. You need a WebSocket client and a JSON
library; neither is in the C++ standard library. The combination below
is IXWebSocket (small, CMake-friendly, TLS via OpenSSL/mbedTLS) +
nlohmann/json (single header):

```cmake
include(FetchContent)
FetchContent_Declare(ixwebsocket
  GIT_REPOSITORY https://github.com/machinezone/IXWebSocket.git
  GIT_TAG v11.4.5)
FetchContent_Declare(nlohmann_json
  GIT_REPOSITORY https://github.com/nlohmann/json.git
  GIT_TAG v3.11.3)
FetchContent_MakeAvailable(ixwebsocket nlohmann_json)
target_link_libraries(myapp PRIVATE ixwebsocket nlohmann_json::nlohmann_json)
```

Alternatives with the same frame code: Boost.Beast (if you already use
Boost.Asio), libwebsockets (the C option — see the note at the end),
or websocketpp (header-only, Asio-based).

```cpp
// Planned SDK syntax (roadmap, does not exist yet — will not compile):
//   restless::Client client("wss://example.com/restless", token);
//   client.live("tasks", {}, [](const nlohmann::json& board) { render(board); });
//   auto ack = client.call("create", {{"title", "Ship it"}}).get();
```

## Patch application

Diffs are `set` / `delete` / `splice` ops with a `path` array of
strings (object keys) and numbers (array indices), applied to a
`nlohmann::json` value:

```cpp
#include <nlohmann/json.hpp>
using nlohmann::json;

static json& navigate(json& root, const json& path, size_t upto) {
    json* cur = &root;
    for (size_t i = 0; i < upto; ++i) {
        const json& seg = path[i];
        cur = seg.is_string() ? &(*cur)[seg.get<std::string>()]
                              : &(*cur)[seg.get<size_t>()];
    }
    return *cur;
}

// Apply Restless patch ops in order, mutating doc in place.
static void applyPatch(json& doc, const json& patch) {
    for (const json& op : patch) {
        const json& path = op.at("path");
        const std::string kind = op.at("op").get<std::string>();
        if (kind == "set" && path.empty()) {
            doc = op.at("value");               // replace the root
        } else if (kind == "set") {
            json& parent = navigate(doc, path, path.size() - 1);
            const json& key = path.back();
            if (parent.is_object()) {
                parent[key.get<std::string>()] = op.at("value");
            } else {
                size_t i = key.get<size_t>();
                if (i == parent.size()) parent.push_back(op.at("value")); // append
                else parent[i] = op.at("value");
            }
        } else if (kind == "delete") {
            json& parent = navigate(doc, path, path.size() - 1);
            const json& key = path.back();
            if (parent.is_object()) parent.erase(key.get<std::string>());
            else parent.erase(key.get<size_t>());
        } else if (kind == "splice") {
            json& target = navigate(doc, path, path.size());
            size_t index = op.at("index").get<size_t>();
            size_t deleteCount = op.at("deleteCount").get<size_t>();
            target.erase(target.begin() + index,
                         target.begin() + index + deleteCount);
            size_t at = index;
            for (const json& item : op.at("items")) {
                target.insert(target.begin() + at++, item);
            }
        } else {
            throw std::runtime_error("unknown patch op " + kind);
        }
    }
}
```

## Client (raw frames)

Connect/auth, subscribe, snapshot+diff replica, actions with an offline
outbox, resume. IXWebSocket is callback-based; frames are funnelled
into a queue so the rest of the code can `pump()` one frame at a time,
like the other language docs. `capabilities: {}` in hello is
deliberate: an extended hello (welcome carries a `resumeToken`) that
opts into nothing — no `batch` or `compressed` frames, so the shapes
handled here are the whole protocol.

```cpp
#include <condition_variable>
#include <deque>
#include <iostream>
#include <mutex>
#include <random>
#include <string>
#include <unordered_map>
#include <ixwebsocket/IXWebSocket.h>

static std::string randomKey() {
    static std::mt19937_64 rng{std::random_device{}()};
    char buf[33];
    std::snprintf(buf, sizeof buf, "%016llx%016llx",
                  (unsigned long long)rng(), (unsigned long long)rng());
    return buf;
}

struct Client {
    std::string url, token;
    ix::WebSocket ws;
    bool connected = false;
    std::string sessionId, resumeToken;
    long long lastSeq = 0;
    std::unordered_map<std::string, json> replicas;      // sub id -> value
    std::unordered_map<std::string, json> subscriptions; // id -> subscribe frame
    std::deque<json> outbox;                             // queued offline
    std::unordered_map<std::string, json> results;       // action id -> ack/error

    std::mutex mutex;
    std::condition_variable cv;
    std::deque<json> inbox;

    Client(std::string url_, std::string token_)
        : url(std::move(url_)), token(std::move(token_)) {
        ws.setUrl(url);
        ws.setOnMessageCallback([this](const ix::WebSocketMessagePtr& msg) {
            if (msg->type == ix::WebSocketMessageType::Message) {
                std::lock_guard<std::mutex> lock(mutex);
                inbox.push_back(json::parse(msg->str));
                cv.notify_one();
            }
            // Ping/pong are handled by IXWebSocket itself.
        });
    }

    void send(const json& frame) { ws.send(frame.dump()); }

    json take() {
        std::unique_lock<std::mutex> lock(mutex);
        cv.wait(lock, [this] { return !inbox.empty(); });
        json frame = inbox.front();
        inbox.pop_front();
        return frame;
    }

    // Dial + hello. Returns `resumed` from the welcome frame.
    bool connect() {
        ws.start(); // async; hello is sent once the socket opens, below
        // Wait for the open event via a first-frame handshake: IXWebSocket
        // queues sends only after Open, so poll readyState briefly.
        while (ws.getReadyState() != ix::ReadyState::Open) {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        json hello = {{"type", "hello"}, {"protocol", 1},
                      {"token", token}, {"capabilities", json::object()}};
        if (!sessionId.empty()) { // resume attempt; server decides
            hello["sessionId"] = sessionId;
            hello["lastSeq"] = lastSeq;
            hello["resumeToken"] = resumeToken;
        }
        send(hello);
        json welcome = take();
        if (welcome.at("type") == "error") {
            throw std::runtime_error(welcome.at("code").get<std::string>() +
                                     ": " + welcome.at("message").get<std::string>());
        }
        sessionId = welcome.at("sessionId").get<std::string>();
        if (welcome.contains("resumeToken")) {
            resumeToken = welcome.at("resumeToken").get<std::string>();
        }
        bool resumed = welcome.at("resumed").get<bool>();
        connected = true;
        if (!resumed) {
            // Subscriptions did not survive; re-subscribe for fresh snapshots.
            lastSeq = welcome.at("seq").get<long long>();
            for (auto& [id, sub] : subscriptions) send(sub);
        }
        // On resumed=true the missed frames replay right after welcome;
        // pump() applies them in seq order.
        for (const json& queued : outbox) send(queued); // keys unchanged
        outbox.clear();
        return resumed;
    }

    void subscribe(const std::string& id, const std::string& query, json args) {
        json frame = {{"type", "subscribe"}, {"id", id},
                      {"query", query}, {"args", std::move(args)}};
        subscriptions[id] = frame;
        if (connected) send(frame);
    }

    // Queue/send an action; returns its id. Ack/error lands in results.
    std::string call(const std::string& name, json args) {
        std::string id = "a-" + randomKey().substr(0, 8);
        json frame = {{"type", "action"}, {"id", id}, {"name", name},
                      {"args", std::move(args)},
                      // One key per logical action, stable across retries.
                      {"idempotencyKey", randomKey()}};
        if (connected) send(frame);
        else outbox.push_back(frame); // offline queue
        return id;
    }

    void disconnect() {
        connected = false;
        ws.stop();
    }

    // Read and apply one frame.
    json pump() {
        json frame = take();
        std::string type = frame.at("type").get<std::string>();
        if (type != "welcome" && frame.contains("seq")) {
            // Advance only as frames are applied: welcome.seq is not
            // proof the replay after it was applied.
            lastSeq = std::max(lastSeq, frame.at("seq").get<long long>());
        }
        if (type == "snapshot") { // also replaces a replica wholesale, any time
            replicas[frame.at("id").get<std::string>()] = frame.at("data");
        } else if (type == "diff") {
            std::string id = frame.at("id").get<std::string>();
            applyPatch(replicas.at(id), frame.at("patch"));
        } else if (type == "ack") {
            results[frame.at("id").get<std::string>()] = frame.at("result");
        } else if (type == "error" && frame.contains("id")) {
            results[frame.at("id").get<std::string>()] = frame;
        }
        return frame;
    }
};

int main() {
    // Task-board server from node-typescript.md, or `npm run demo`.
    Client c("ws://127.0.0.1:4731/restless", "demo");
    std::cout << "resumed: " << c.connect() << "\n";
    c.subscribe("s1", "tasks", json::object());
    c.pump(); // snapshot
    std::cout << "board: " << c.replicas["s1"].dump() << "\n";

    std::string id = c.call("create", {{"title", "From C++"}});
    while (!c.results.count(id)) c.pump(); // diff may arrive before the ack
    std::cout << "ack: " << c.results[id].dump() << "\n";
    std::cout << "board: " << c.replicas["s1"].dump() << "\n";

    // Offline queue + resume.
    c.disconnect();
    std::string queued = c.call("toggle", {{"id", "t2"}});
    std::cout << "resumed: " << c.connect() << "\n";
    while (!c.results.count(queued)) c.pump();
    std::cout << "board: " << c.replicas["s1"].dump() << "\n";
}
```

## Operation by operation

| Operation | Today (raw, above) | Planned SDK (roadmap) |
|---|---|---|
| Connect/auth | `c.connect()` sends hello with token + `capabilities: {}` | `restless::Client(url, token)` |
| Subscribe | `c.subscribe("s1", "tasks", {})` | `client.live("tasks", args, cb)` |
| Snapshot/diff | `c.pump()` applies to `c.replicas["s1"]` | callback receives each new replica |
| Action | `id = c.call("create", …)`, result in `c.results[id]` | `client.call("create", …)` → future |
| Offline queue | `call()` while disconnected pushes to `c.outbox` | built in |
| Resume | `connect()` re-hellos with `sessionId`/`lastSeq`/`resumeToken` | built in |

## Testing

Patch logic is pure; test it without a server:

```cpp
// e.g. with Catch2 or plain asserts in a test main()
json doc = json::parse(R"({"tasks":[{"id":"t1","done":false}],"count":1})");
json patch = json::parse(R"([
    {"op":"set","path":["tasks",0,"done"],"value":true},
    {"op":"splice","path":["tasks"],"index":1,"deleteCount":0,
     "items":[{"id":"t2","done":false}]},
    {"op":"set","path":["count"],"value":2}])");
applyPatch(doc, patch);
assert(doc["count"] == 2);
assert(doc["tasks"][1]["id"] == "t2");
```

Then script the task-board flow (`main()` above) against a running
server and assert on the replica, on `resumed == true` after a drop,
and on idempotency: send the same action frame twice with one
`idempotencyKey`; the board gains one task and both acks carry the same
result. When the conformance vectors land (PR #35, not on `main` yet),
feed their patch cases to `applyPatch` and their frame cases to your
parser — that is the cross-language contract.

## Pitfalls

- **References into `json` trees dangle:** `navigate` returns a
  reference; a `splice`/`erase` on an ancestor invalidates references
  taken earlier in the same op. The snippet re-navigates per op — keep
  it that way.
- **`operator[]` on a missing key creates it** (and converts `null` to
  object/array). Use `.at()` for frame fields you require, so a
  malformed frame throws instead of silently mutating your replica.
- **Path indices are JSON numbers:** `seg.is_string()` distinguishes
  object keys from array indices; `set` at index `size()` means
  append, empty `path` replaces the root.
- **Diff before ack:** wait for replica state *and* the ack.
- **Do not advance `lastSeq` to `welcome.seq`** on a resumed session:
  replay frames arrive *after* welcome. Advance only as frames apply.
- **A snapshot can replace your replica at any time.** Handle
  `snapshot` for an existing subscription id, not just the first one.
- **Idempotency keys:** one per logical action, generated when first
  queued, reused verbatim on flush/retry. Use a real RNG
  (`std::random_device` as above), not `rand()` seeded with time.
- **Threading:** IXWebSocket callbacks run on its own thread; the
  queue above keeps frame application on your thread. Do not block in
  the message callback, and do not call `ws.stop()` from inside it.
- **`wss://` needs TLS built in:** IXWebSocket must be compiled with
  OpenSSL or mbedTLS support (`USE_TLS`); without it `wss://` fails at
  connect. Keep certificate verification on — the token is a bearer
  secret.
- **Reconnect is yours to drive:** IXWebSocket has its own automatic
  reconnection; if you enable it, it reopens the socket *without*
  re-sending hello, which the server will reject (hello must be the
  first frame). Either disable it and reconnect through `connect()`
  as above, or send hello from the Open callback every time.

## C note

In plain C, libwebsockets is the usual transport and cJSON or jansson
the JSON parser. The frame logic is identical — hello/subscribe/action
out, welcome/snapshot/diff/ack/error in, patch ops applied to your
document tree — but every step is manual memory management, and
libwebsockets' callback model (`LWS_CALLBACK_CLIENT_RECEIVE`,
writable callbacks for sends) makes the pump-loop shape above something
you build yourself. If C++ is available in your project, prefer it for
the client; reserve C for embedding where it is required.
