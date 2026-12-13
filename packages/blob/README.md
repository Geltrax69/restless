# @geltraxgt/restless-blob

Chunked resumable uploads/downloads with sha256 content addressing and
dedupe. The resumable shape (create an upload, write chunks at offsets,
ask for status to resume, complete) is borrowed from tus; this code is
from scratch and much smaller. Node stdlib only, no runtime dependencies.

Store the returned `blob:sha256:<hash>` ref in your live state; the bytes
live on disk, addressed by their hash.

## Use

```ts
import { createServer } from 'node:http';
import { createBlobStore } from '@geltraxgt/restless-blob';

const blobs = createBlobStore({ dir: './.restless/blobs' });

// Programmatic upload. Chunks may arrive out of order and ranges may be
// retried; status.offset is always the next contiguous byte to send.
const uploadId = blobs.createUpload({ size: data.length, name: 'photo.jpg' });
blobs.writeChunk(uploadId, 0, data.subarray(0, 65536));
// ...disconnect / restart here is fine: state is persisted per chunk.
const { offset } = blobs.uploadStatus(uploadId); // resume from here
blobs.writeChunk(uploadId, offset, data.subarray(offset));
const { ref, hash, size, deduped } = blobs.completeUpload(uploadId);
// ref === "blob:sha256:<hash>"; deduped === true if identical bytes
// were already stored (they are kept exactly once).

blobs.get(ref);    // Buffer; accepts a bare hash too
blobs.exists(ref); // boolean

// Or over HTTP, with Range downloads:
createServer(blobs.handler()).listen(8080);
```

HTTP routes (base path configurable, default `/blobs`):

```
POST /blobs/uploads                      {size?, name?} -> 201 {uploadId, offset, ...}
PUT  /blobs/uploads/:id/chunks?offset=N  raw bytes      -> status JSON (PATCH also works)
GET  /blobs/uploads/:id                                   -> status JSON (resume point)
POST /blobs/uploads/:id/complete                          -> {ref, hash, size, deduped}
GET  /blobs/:hash                        Range, ETag/304, immutable Cache-Control
```

## API

- `createBlobStore({ dir, maxUploadSize?, maxChunkSize?, fsync? })`
  - `dir` (required): owned by the store; `blobs/` + `uploads/` inside.
  - `maxUploadSize`: reject larger declared/written uploads.
  - `maxChunkSize`: HTTP chunk body limit, default 64 MiB.
  - `fsync` default true: chunk bytes are fsynced before the status that
    acknowledges them, so an acknowledged offset survives a crash.
- `.createUpload({ size?, name? }) -> uploadId` (alias `.create`)
- `.writeChunk(uploadId, offset, Buffer) -> status`
- `.uploadStatus(uploadId) -> { uploadId, name?, size?, offset, received, complete, hash?, ref? }`
  (alias `.status`). `offset` is the resume point; `received` counts all
  bytes including out-of-order ranges.
- `.completeUpload(uploadId) -> { ref, hash, size, deduped }`
  (alias `.complete`). Throws `BlobError` code `conflict` if bytes are
  missing/gapped. Idempotent: completing twice returns the same result.
- `.abortUpload(uploadId)`, `.get(hashOrRef) -> Buffer`,
  `.exists(hashOrRef)`, `.info(hashOrRef) -> {hash, ref, size} | null`
- `.handler({ basePath?, maxChunkSize?, cacheControl? })` — node:http
  handler. Single-range `Range` requests get 206 + `Content-Range`;
  unsatisfiable ranges 416; malformed/multi-range headers are ignored
  (full 200), as RFC 9110 permits. Errors are JSON `{error, message}`
  with 400/404/409/413 mapping from `BlobError.code`.
- `BlobError` (with `.code`), `parseBlobRef`, `blobRef` are exported.

The API is synchronous (fs sync calls); results can also be awaited.

## Honest limits

- Synchronous fs blocks the event loop during chunk writes and the
  completion hash. Fine for an embedded store and moderate file sizes;
  for sustained large-file traffic put it behind its own process.
- One process should own a store directory at a time. There is no
  cross-process locking; a second instance can read/resume state written
  by a previous one (restart), but concurrent writers can interleave
  metadata.
- No refcounting or garbage collection: completed blobs are never deleted
  by this package, and abandoned uploads stay until `abortUpload` (or you
  prune `uploads/` by age). Dedupe means a blob may back many refs, so
  deletion needs your own accounting.
- Downloads are `application/octet-stream`; the original filename is kept
  on the upload, not the blob, because deduped content can arrive under
  many names.
- No auth on the HTTP handler — mount it behind your own checks if uploads
  are not public. Upload ids are 128-bit random and hashes/ids are
  strictly validated (no path traversal), but anyone who can reach the
  handler can upload.
