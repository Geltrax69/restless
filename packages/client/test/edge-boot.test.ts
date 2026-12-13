import { test } from "node:test";
import assert from "node:assert";
import { createServer, type Server } from "node:http";
import { WebSocket } from "ws";
import { createRestlessServer, type RestlessServer } from "@geltraxgt/restless-server";
import { createEdge, createEdgeAutoPublisher, type SignedChunk } from "@geltraxgt/restless-edge";
import { RestlessClient, type WebSocketImpl } from "../src/index.js";

const WS = WebSocket as unknown as WebSocketImpl;

async function waitFor(pred: () => boolean, what: string, timeoutMs = 3000): Promise<void> {
  const startAt = Date.now();
  while (!pred()) {
    if (Date.now() - startAt > timeoutMs) throw new Error(`timed out waiting for ${what}`);
    await new Promise((r) => setTimeout(r, 10));
  }
}

interface Board {
  items: string[];
}

/**
 * Fix 4 acceptance, end to end with real HTTP + real WebSocket:
 * change -> edge chunk updated -> client boots from edge ->
 * diff catchup by seq -> state exact. Cache headers asserted on
 * both the mutable latest pointer and the immutable chunk.
 */
test("fix4 integration: auto-publish, edge boot, seq catchup exact, cache headers", async () => {
  const state: Board = { items: ["a"] };
  const edge = createEdge({ secret: "integration-test-secret" });
  const http: Server = createServer(edge.handler());
  await new Promise<void>((resolve) => http.listen(0, "127.0.0.1", resolve));
  const address = http.address();
  assert.ok(address && typeof address === "object");
  const base = `http://127.0.0.1:${address.port}`;

  const server: RestlessServer = createRestlessServer({
    edge: createEdgeAutoPublisher(edge, { baseUrl: base }),
  });
  server.live("board", () => ({ items: [...state.items] }), {
    public: true,
    publicArgs: [{}],
  });
  server.action("add", (args: { item: string }) => {
    state.items.push(args.item);
    return state.items.length;
  });
  server.attach(http, "/restless");
  const wsUrl = `ws://127.0.0.1:${address.port}/restless`;

  const clients: RestlessClient[] = [];
  try {
    // Seed: publicArgs auto-publish lands at seq 1.
    const seeded = await server.publishEdge("board", {});
    assert.strictEqual(seeded?.seq, 1);
    const firstChunk = edge.latest("board", {});
    assert.ok(firstChunk);
    assert.deepStrictEqual(
      firstChunk.chunk.kind === "snapshot" ? firstChunk.chunk.data : null,
      { items: ["a"] },
    );

    // Changes auto-publish: edge pointer moves, seq advances.
    await server.runAction("add", { item: "b" });
    await server.runAction("add", { item: "c" });
    const latest = edge.latest("board", {});
    assert.ok(latest);
    assert.notStrictEqual(latest.hash, firstChunk.hash);
    assert.strictEqual(latest.chunk.kind === "snapshot" ? latest.chunk.seq : null, 3);
    assert.strictEqual(server.edgeSnapshot("board", {})?.seq, 3);

    // Latest pointer over HTTP: revalidation headers + exact body.
    const latestRes = await fetch(`${base}${edge.snapshotUrl("board", {})}`);
    assert.strictEqual(latestRes.status, 200);
    assert.strictEqual(
      latestRes.headers.get("cache-control"),
      "public, max-age=0, stale-while-revalidate=30",
    );
    assert.strictEqual(latestRes.headers.get("etag"), latest.etag);
    assert.strictEqual(latestRes.headers.get("content-location"), latest.url);
    const latestBody = (await latestRes.json()) as SignedChunk;
    assert.strictEqual(edge.verify(latestBody), true);
    assert.deepStrictEqual(
      latestBody.chunk.kind === "snapshot" ? latestBody.chunk.data : null,
      { items: ["a", "b", "c"] },
    );

    // Immutable chunk: long cache, 304 on revalidation.
    const immutableRes = await fetch(`${base}${firstChunk.url}`, {
      headers: { "If-None-Match": firstChunk.etag },
    });
    assert.strictEqual(immutableRes.status, 304);
    assert.strictEqual(
      immutableRes.headers.get("cache-control"),
      "public, max-age=31536000, stale-while-revalidate=86400",
    );
    await immutableRes.text();

    // Client A boots from the *stale pinned* seq-1 chunk, renders it
    // before connecting, then diff-catches-up to exact current state.
    const emissionsA: Board[] = [];
    const clientA = new RestlessClient(wsUrl, {
      WebSocketImpl: WS,
      edgeBoot: { snapshotUrl: `${base}${firstChunk.url}` },
    });
    clients.push(clientA);
    const subA = clientA.live<Board>("board", {}, (board) => emissionsA.push(board));
    await waitFor(() => subA.get() !== undefined, "edge boot seed before connect");
    assert.deepStrictEqual(subA.get(), { items: ["a"] }, "booted from edge snapshot");
    assert.strictEqual(clientA.connected, false);
    await clientA.connect();
    await waitFor(
      () => JSON.stringify(subA.get()) === JSON.stringify({ items: ["a", "b", "c"] }),
      "diff catchup to exact state",
    );
    assert.deepStrictEqual(emissionsA, [{ items: ["a"] }, { items: ["a", "b", "c"] }]);

    // Client B boots via the welcome-advertised template (edgeBoot:true):
    // one emission (seed), empty catchup diff suppressed, fetch counted.
    const fetchedUrls: string[] = [];
    const countingFetch: typeof fetch = (input, init) => {
      fetchedUrls.push(String(input));
      return fetch(input, init);
    };
    const emissionsB: Board[] = [];
    const clientB = new RestlessClient(wsUrl, {
      WebSocketImpl: WS,
      edgeBoot: { fetchImpl: countingFetch },
    });
    clients.push(clientB);
    const subB = clientB.live<Board>("board", {}, (board) => emissionsB.push(board));
    await clientB.connect();
    await waitFor(() => subB.get() !== undefined, "advertised edge boot");
    assert.deepStrictEqual(subB.get(), { items: ["a", "b", "c"] });
    assert.strictEqual(
      clientB.edgeSnapshotUrl,
      `${base}/edge/latest/{query}?args={args}`,
      "welcome advertised the snapshot URL template",
    );
    assert.ok(
      fetchedUrls.some((u) => u.startsWith(`${base}/edge/latest/board?args=`)),
      `boot fetched the latest pointer, got ${JSON.stringify(fetchedUrls)}`,
    );
    // Give the empty catchup diff a chance to (not) re-emit.
    await new Promise((r) => setTimeout(r, 50));
    assert.deepStrictEqual(emissionsB, [{ items: ["a", "b", "c"] }]);

    // A live change through client B updates both replicas AND the edge.
    await clientB.call("add", { item: "d" });
    await waitFor(
      () => JSON.stringify(subA.get()) === JSON.stringify({ items: ["a", "b", "c", "d"] }),
      "client A live diff after boot",
    );
    assert.deepStrictEqual(subB.get(), { items: ["a", "b", "c", "d"] });
    const afterChange = edge.latest("board", {});
    assert.strictEqual(
      afterChange?.chunk.kind === "snapshot" ? afterChange.chunk.seq : null,
      4,
      "action auto-published to edge",
    );
    const revalidate = await fetch(`${base}${edge.snapshotUrl("board", {})}`, {
      headers: { "If-None-Match": latest.etag },
    });
    assert.strictEqual(revalidate.status, 200, "old ETag no longer matches pointer");
    assert.strictEqual(revalidate.headers.get("etag"), afterChange?.etag);
    await revalidate.text();

    // Boot failure (404) falls back to a normal server snapshot.
    const bootErrors: unknown[] = [];
    const clientC = new RestlessClient(wsUrl, {
      WebSocketImpl: WS,
      edgeBoot: {
        snapshotUrl: `${base}/edge/latest/nope?args=%7B%7D`,
        onBootError: (e) => bootErrors.push(e),
      },
    });
    clients.push(clientC);
    const subC = clientC.live<Board>("board", {}, () => {});
    await clientC.connect();
    await waitFor(() => subC.get() !== undefined, "fallback snapshot");
    assert.deepStrictEqual(subC.get(), { items: ["a", "b", "c", "d"] });
    assert.strictEqual(bootErrors.length, 1);

    // Tampered chunk (hash mismatch) is rejected, never emitted.
    const tamperErrors: unknown[] = [];
    const tamperingFetch: typeof fetch = async (input, init) => {
      const res = await fetch(input, init);
      const body = (await res.json()) as SignedChunk;
      if (body.chunk.kind === "snapshot") {
        (body.chunk.data as Board).items = ["evil"];
      }
      return new Response(JSON.stringify(body), {
        status: 200,
        headers: { "content-type": "application/json" },
      });
    };
    const emissionsD: Board[] = [];
    const clientD = new RestlessClient(wsUrl, {
      WebSocketImpl: WS,
      edgeBoot: {
        snapshotUrl: `${base}${edge.snapshotUrl("board", {})}`,
        fetchImpl: tamperingFetch,
        onBootError: (e) => tamperErrors.push(e),
      },
    });
    clients.push(clientD);
    const subD = clientD.live<Board>("board", {}, (board) => emissionsD.push(board));
    await clientD.connect();
    await waitFor(() => subD.get() !== undefined, "tamper fallback snapshot");
    assert.deepStrictEqual(subD.get(), { items: ["a", "b", "c", "d"] });
    assert.ok(emissionsD.every((b) => !b.items.includes("evil")));
    assert.strictEqual(tamperErrors.length, 1);
    assert.match(String(tamperErrors[0]), /hash mismatch/);
  } finally {
    for (const c of clients) c.close();
    await server.close();
    http.closeAllConnections?.();
    await new Promise<void>((resolve) => http.close(() => resolve()));
  }
});
