import assert from 'node:assert';
import { createHash, randomBytes } from 'node:crypto';
import * as fs from 'node:fs';
import { createServer, type Server } from 'node:http';
import * as os from 'node:os';
import * as path from 'node:path';
import { test } from 'node:test';
import {
  BlobError,
  blobRef,
  createBlobStore,
  parseBlobRef,
} from '../src/index.js';

function tempStore(opts: { maxUploadSize?: number } = {}) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'restless-blob-'));
  return { dir, store: createBlobStore({ dir, ...opts }) };
}

const sha256 = (data: Buffer) => createHash('sha256').update(data).digest('hex');

test('chunked upload -> complete -> content-addressed ref, get round-trips', () => {
  const { store } = tempStore();
  const data = randomBytes(100_000);
  const id = store.createUpload({ size: data.length, name: 'photo.bin' });
  assert.equal(typeof id, 'string');

  let status = store.writeChunk(id, 0, data.subarray(0, 40_000));
  assert.equal(status.offset, 40_000);
  assert.equal(status.received, 40_000);
  assert.equal(status.complete, false);

  status = store.writeChunk(id, 40_000, data.subarray(40_000));
  assert.equal(status.offset, data.length);

  const result = store.completeUpload(id);
  assert.equal(result.hash, sha256(data));
  assert.equal(result.ref, `blob:sha256:${sha256(data)}`);
  assert.equal(result.size, data.length);
  assert.equal(result.deduped, false);

  assert.deepEqual(store.get(result.hash), data);
  assert.deepEqual(store.get(result.ref), data, 'ref form accepted');
  assert.equal(store.exists(result.ref), true);
  assert.equal(store.info(result.hash)?.size, data.length);

  // Completing again is an idempotent retry, same result.
  assert.deepEqual(store.completeUpload(id), result);
  assert.equal(store.uploadStatus(id).complete, true);
});

test('resume after partial upload, including across a store restart', () => {
  const { dir, store } = tempStore();
  const data = Buffer.from('resume-me-'.repeat(1000));
  const id = store.createUpload({ size: data.length });
  store.writeChunk(id, 0, data.subarray(0, 3000));
  // Client "disconnects" here. A brand-new store instance over the same
  // directory (server restart) must still know where to resume from.
  const reopened = createBlobStore({ dir });
  const status = reopened.uploadStatus(id);
  assert.equal(status.offset, 3000);
  assert.equal(status.received, 3000);
  assert.equal(status.size, data.length);

  reopened.writeChunk(id, status.offset, data.subarray(status.offset));
  const result = reopened.completeUpload(id);
  assert.equal(result.hash, sha256(data));
  assert.deepEqual(reopened.get(result.ref), data);
});

test('out-of-order chunks, gaps block completion, retry of a range is harmless', () => {
  const { store } = tempStore();
  const data = randomBytes(9000);
  const id = store.createUpload({ size: data.length });
  // Second third first: received counts it, offset (resume point) stays 0.
  let status = store.writeChunk(id, 6000, data.subarray(6000));
  assert.equal(status.received, 3000);
  assert.equal(status.offset, 0);

  assert.throws(
    () => store.completeUpload(id),
    (err: unknown) => err instanceof BlobError && err.code === 'conflict',
  );

  store.writeChunk(id, 0, data.subarray(0, 3000));
  status = store.writeChunk(id, 0, data.subarray(0, 3000)); // retry
  assert.equal(status.received, 6000, 'retry does not double-count');
  assert.equal(status.offset, 3000);

  store.writeChunk(id, 3000, data.subarray(3000, 6000));
  const result = store.completeUpload(id);
  assert.equal(result.hash, sha256(data));
});

test('dedupe: identical content uploaded twice is stored once', () => {
  const { dir, store } = tempStore();
  const data = randomBytes(50_000);

  const first = store.createUpload({ size: data.length, name: 'a.bin' });
  store.writeChunk(first, 0, data);
  const r1 = store.completeUpload(first);
  assert.equal(r1.deduped, false);

  const second = store.createUpload({ size: data.length, name: 'b.bin' });
  store.writeChunk(second, 0, data.subarray(0, 10_000));
  store.writeChunk(second, 10_000, data.subarray(10_000));
  const r2 = store.completeUpload(second);
  assert.equal(r2.deduped, true);
  assert.equal(r2.hash, r1.hash);
  assert.equal(r2.ref, r1.ref);

  // Exactly one blob file on disk.
  const blobFiles: string[] = [];
  for (const shard of fs.readdirSync(path.join(dir, 'blobs'))) {
    for (const file of fs.readdirSync(path.join(dir, 'blobs', shard))) {
      blobFiles.push(file);
    }
  }
  assert.deepEqual(blobFiles, [r1.hash]);
});

test('validation: oversize, unknown ids, traversal, empty file, aliases', () => {
  const { store } = tempStore({ maxUploadSize: 1024 });
  assert.throws(
    () => store.createUpload({ size: 2048 }),
    (err: unknown) => err instanceof BlobError && err.code === 'too_large',
  );

  const id = store.create({ size: 10 }); // alias
  assert.throws(() => store.writeChunk(id, 5, Buffer.alloc(10)), BlobError);
  assert.throws(() => store.writeChunk(id, -1, Buffer.alloc(1)), BlobError);
  assert.equal(store.status(id).offset, 0); // alias

  assert.throws(
    () => store.uploadStatus('does-not-exist'),
    (err: unknown) => err instanceof BlobError && err.code === 'not_found',
  );
  assert.throws(() => store.uploadStatus('../../etc/passwd'), BlobError);
  assert.throws(() => store.get('../../etc/passwd'), BlobError);
  assert.equal(store.exists('../../etc/passwd'), false);
  assert.equal(store.info('nope'), null);
  assert.throws(
    () => store.get('a'.repeat(64)),
    (err: unknown) => err instanceof BlobError && err.code === 'not_found',
  );

  // Empty file completes to the well-known empty sha256.
  const empty = store.createUpload({ size: 0 });
  const result = store.complete(empty); // alias
  assert.equal(
    result.hash,
    'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855',
  );
  assert.equal(result.size, 0);
  assert.deepEqual(store.get(result.ref), Buffer.alloc(0));

  assert.equal(parseBlobRef(result.ref), result.hash);
  assert.equal(blobRef(result.hash), result.ref);
  assert.throws(() => parseBlobRef('blob:md5:abc'), BlobError);

  // Writing to a completed upload conflicts.
  assert.throws(
    () => store.writeChunk(empty, 0, Buffer.from('x')),
    (err: unknown) => err instanceof BlobError && err.code === 'conflict',
  );
});

test('abort discards a partial upload', () => {
  const { store } = tempStore();
  const id = store.createUpload({ size: 100 });
  store.writeChunk(id, 0, Buffer.alloc(50));
  store.abortUpload(id);
  assert.throws(() => store.uploadStatus(id), BlobError);
});

// --- HTTP handler against a real server ---

async function withServer(
  fn: (base: string) => Promise<void>,
): Promise<void> {
  const { store } = tempStore();
  const server: Server = createServer(store.handler());
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const address = server.address();
  assert.ok(address && typeof address === 'object');
  try {
    await fn(`http://127.0.0.1:${address.port}`);
  } finally {
    server.close();
  }
}

test('http: create, partial chunk, resume via status, complete, download', async () => {
  await withServer(async (base) => {
    const data = randomBytes(70_000);

    const created = await fetch(`${base}/blobs/uploads`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ size: data.length, name: 'x.bin' }),
    });
    assert.equal(created.status, 201);
    const { uploadId } = (await created.json()) as { uploadId: string };
    assert.ok(uploadId);

    const put = (offset: number, body: Buffer) =>
      fetch(`${base}/blobs/uploads/${uploadId}/chunks?offset=${offset}`, {
        method: 'PUT',
        body: new Uint8Array(body),
      });

    const first = await put(0, data.subarray(0, 30_000));
    assert.equal(first.status, 200);
    assert.equal(((await first.json()) as { offset: number }).offset, 30_000);

    // "Reconnect": ask where to resume from instead of starting over.
    const statusRes = await fetch(`${base}/blobs/uploads/${uploadId}`);
    assert.equal(statusRes.status, 200);
    const status = (await statusRes.json()) as { offset: number; size: number };
    assert.equal(status.offset, 30_000);
    assert.equal(status.size, data.length);

    const rest = await put(status.offset, data.subarray(status.offset));
    assert.equal(rest.status, 200);
    await rest.json();

    const completed = await fetch(`${base}/blobs/uploads/${uploadId}/complete`, {
      method: 'POST',
    });
    assert.equal(completed.status, 200);
    const result = (await completed.json()) as {
      ref: string;
      hash: string;
      size: number;
      deduped: boolean;
    };
    assert.equal(result.hash, sha256(data));
    assert.equal(result.ref, `blob:sha256:${result.hash}`);
    assert.equal(result.deduped, false);

    const download = await fetch(`${base}/blobs/${result.hash}`);
    assert.equal(download.status, 200);
    assert.equal(download.headers.get('etag'), `"${result.hash}"`);
    assert.equal(download.headers.get('accept-ranges'), 'bytes');
    assert.match(download.headers.get('cache-control') ?? '', /immutable/);
    assert.deepEqual(Buffer.from(await download.arrayBuffer()), data);
  });
});

test('http: Range requests (middle, open-ended, suffix), 416, 304, HEAD', async () => {
  await withServer(async (base) => {
    const data = Buffer.from('0123456789'.repeat(100)); // 1000 bytes
    const created = await fetch(`${base}/blobs/uploads`, {
      method: 'POST',
      body: JSON.stringify({ size: data.length }),
    });
    const { uploadId } = (await created.json()) as { uploadId: string };
    await fetch(`${base}/blobs/uploads/${uploadId}/chunks?offset=0`, {
      method: 'PUT',
      body: new Uint8Array(data),
    });
    const completed = await fetch(`${base}/blobs/uploads/${uploadId}/complete`, {
      method: 'POST',
    });
    const { hash } = (await completed.json()) as { hash: string };

    const middle = await fetch(`${base}/blobs/${hash}`, {
      headers: { Range: 'bytes=100-199' },
    });
    assert.equal(middle.status, 206);
    assert.equal(middle.headers.get('content-range'), 'bytes 100-199/1000');
    assert.equal(middle.headers.get('content-length'), '100');
    assert.deepEqual(Buffer.from(await middle.arrayBuffer()), data.subarray(100, 200));

    const open = await fetch(`${base}/blobs/${hash}`, {
      headers: { Range: 'bytes=990-' },
    });
    assert.equal(open.status, 206);
    assert.equal(open.headers.get('content-range'), 'bytes 990-999/1000');
    assert.deepEqual(Buffer.from(await open.arrayBuffer()), data.subarray(990));

    const suffix = await fetch(`${base}/blobs/${hash}`, {
      headers: { Range: 'bytes=-10' },
    });
    assert.equal(suffix.status, 206);
    assert.equal(suffix.headers.get('content-range'), 'bytes 990-999/1000');
    assert.deepEqual(Buffer.from(await suffix.arrayBuffer()), data.subarray(990));

    const clamped = await fetch(`${base}/blobs/${hash}`, {
      headers: { Range: 'bytes=995-5000' },
    });
    assert.equal(clamped.status, 206);
    assert.equal(clamped.headers.get('content-range'), 'bytes 995-999/1000');
    await clamped.arrayBuffer();

    const unsatisfiable = await fetch(`${base}/blobs/${hash}`, {
      headers: { Range: 'bytes=1000-' },
    });
    assert.equal(unsatisfiable.status, 416);
    assert.equal(unsatisfiable.headers.get('content-range'), 'bytes */1000');
    await unsatisfiable.text();

    const notModified = await fetch(`${base}/blobs/${hash}`, {
      headers: { 'If-None-Match': `"${hash}"` },
    });
    assert.equal(notModified.status, 304);
    assert.equal(await notModified.text(), '');

    const head = await fetch(`${base}/blobs/${hash}`, { method: 'HEAD' });
    assert.equal(head.status, 200);
    assert.equal(head.headers.get('content-length'), '1000');
    assert.equal(await head.text(), '');
  });
});

test('http: errors — incomplete complete 409, unknown blob/upload 404, bad offset 400', async () => {
  await withServer(async (base) => {
    const created = await fetch(`${base}/blobs/uploads`, {
      method: 'POST',
      body: JSON.stringify({ size: 100 }),
    });
    const { uploadId } = (await created.json()) as { uploadId: string };

    const incomplete = await fetch(`${base}/blobs/uploads/${uploadId}/complete`, {
      method: 'POST',
    });
    assert.equal(incomplete.status, 409);
    await incomplete.json();

    const badOffset = await fetch(
      `${base}/blobs/uploads/${uploadId}/chunks?offset=-5`,
      { method: 'PUT', body: new Uint8Array([1]) },
    );
    assert.equal(badOffset.status, 400);
    await badOffset.json();

    const unknownBlob = await fetch(`${base}/blobs/${'b'.repeat(64)}`);
    assert.equal(unknownBlob.status, 404);
    await unknownBlob.json();

    const unknownUpload = await fetch(`${base}/blobs/uploads/nope-nope-nope`);
    assert.equal(unknownUpload.status, 404);
    await unknownUpload.json();

    const traversal = await fetch(`${base}/blobs/..%2f..%2fetc%2fpasswd`);
    assert.equal(traversal.status, 400);
    await traversal.json();
  });
});
