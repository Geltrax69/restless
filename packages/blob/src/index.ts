/**
 * @geltraxgt/restless-blob — chunked resumable uploads with sha256 content addressing
 * and dedupe. The resumable-upload shape (create, write chunks at offsets,
 * ask for status to resume, complete) is borrowed from tus; this code is
 * from scratch and deliberately much smaller.
 *
 * Layout under `dir`:
 *   blobs/<first-2-hex>/<sha256>        completed, content-addressed blobs
 *   uploads/<uploadId>/data.part        in-progress bytes
 *   uploads/<uploadId>/meta.json        name/size/received-intervals/result
 *
 * Upload state is persisted after every chunk (data fsynced before the
 * metadata that acknowledges it), so an upload can resume after a client
 * disconnect *or* a server restart: `uploadStatus` reports the next
 * contiguous offset to send from. Completing an upload hashes the bytes;
 * if that hash already exists the partial is discarded and the result is
 * `deduped: true` — identical content is stored once, however many times
 * it is uploaded.
 *
 * The API is synchronous (fs sync calls) so results can be used directly
 * or awaited. That blocks the event loop during chunk writes and hashing;
 * it is a deliberate simplicity trade-off for an embedded store, documented
 * in the README. One process should own a store directory at a time.
 */
import { createHash, randomBytes } from 'node:crypto';
import * as fs from 'node:fs';
import type { IncomingMessage, ServerResponse } from 'node:http';
import * as path from 'node:path';

export type BlobErrorCode =
  | 'not_found'
  | 'bad_request'
  | 'conflict'
  | 'too_large';

export class BlobError extends Error {
  readonly code: BlobErrorCode;
  constructor(code: BlobErrorCode, message: string) {
    super(message);
    this.name = 'BlobError';
    this.code = code;
  }
}

export interface BlobStoreOptions {
  /** Directory the store owns. Created if missing. */
  dir: string;
  /** Reject uploads (declared or written) larger than this. Default: none. */
  maxUploadSize?: number;
  /** HTTP handler: reject a single chunk body larger than this.
   * Default 64 MiB. */
  maxChunkSize?: number;
  /** fsync chunk data before acknowledging it. Default true. */
  fsync?: boolean;
}

export interface CreateUploadInput {
  /** Declared total size in bytes, if known. Enforced on write/complete. */
  size?: number;
  name?: string;
}

export interface UploadStatus {
  uploadId: string;
  name?: string;
  /** Declared size, if the client provided one. */
  size?: number;
  /** Next contiguous offset: resume sending from here. */
  offset: number;
  /** Total bytes received, including any out-of-order ranges. */
  received: number;
  complete: boolean;
  hash?: string;
  ref?: string;
}

export interface CompleteResult {
  /** `blob:sha256:<hash>` — store this in your live state. */
  ref: string;
  hash: string;
  size: number;
  /** True when identical content was already stored. */
  deduped: boolean;
}

export interface BlobInfo {
  hash: string;
  ref: string;
  size: number;
}

const HASH_RE = /^[a-f0-9]{64}$/;
const UPLOAD_ID_RE = /^[A-Za-z0-9_-]{8,128}$/;
const REF_PREFIX = 'blob:sha256:';

type Interval = [number, number]; // [start, end)

interface UploadMeta {
  uploadId: string;
  name?: string;
  size?: number;
  createdAt: string;
  intervals: Interval[];
  result?: CompleteResult;
}

/** Accept a bare sha256 hex hash or a `blob:sha256:<hash>` ref. */
export function parseBlobRef(hashOrRef: string): string {
  const hash = hashOrRef.startsWith(REF_PREFIX)
    ? hashOrRef.slice(REF_PREFIX.length)
    : hashOrRef;
  if (!HASH_RE.test(hash)) {
    throw new BlobError(
      'bad_request',
      `invalid blob hash/ref: ${JSON.stringify(hashOrRef)}`,
    );
  }
  return hash;
}

export function blobRef(hash: string): string {
  return `${REF_PREFIX}${parseBlobRef(hash)}`;
}

function mergeInterval(intervals: Interval[], start: number, end: number): Interval[] {
  if (end <= start) return intervals;
  const merged: Interval[] = [];
  let [s, e] = [start, end];
  for (const [a, b] of intervals) {
    if (b < s || a > e) {
      merged.push([a, b]);
    } else {
      s = Math.min(s, a);
      e = Math.max(e, b);
    }
  }
  merged.push([s, e]);
  merged.sort((x, y) => x[0] - y[0]);
  return merged;
}

function contiguousOffset(intervals: Interval[]): number {
  return intervals.length > 0 && intervals[0][0] === 0 ? intervals[0][1] : 0;
}

function receivedBytes(intervals: Interval[]): number {
  return intervals.reduce((sum, [a, b]) => sum + (b - a), 0);
}

function maxEnd(intervals: Interval[]): number {
  return intervals.length > 0 ? intervals[intervals.length - 1][1] : 0;
}

export interface BlobStore {
  createUpload(input?: CreateUploadInput): string;
  /** Alias for createUpload. */
  create(input?: CreateUploadInput): string;
  writeChunk(
    uploadId: string,
    offset: number,
    data: Buffer | Uint8Array,
  ): UploadStatus;
  uploadStatus(uploadId: string): UploadStatus;
  /** Alias for uploadStatus. */
  status(uploadId: string): UploadStatus;
  completeUpload(uploadId: string): CompleteResult;
  /** Alias for completeUpload. */
  complete(uploadId: string): CompleteResult;
  /** Discard an in-progress upload and its partial bytes. */
  abortUpload(uploadId: string): void;
  get(hashOrRef: string): Buffer;
  exists(hashOrRef: string): boolean;
  info(hashOrRef: string): BlobInfo | null;
  handler(
    opts?: BlobHandlerOptions,
  ): (req: IncomingMessage, res: ServerResponse) => Promise<void>;
}

export interface BlobHandlerOptions {
  /** URL prefix. Default `/blobs`. Routes:
   * POST   <base>/uploads
   * PUT    <base>/uploads/:id/chunks?offset=N   (PATCH also accepted)
   * GET    <base>/uploads/:id                   (resume status)
   * POST   <base>/uploads/:id/complete
   * GET    <base>/:hash                         (Range + ETag/304)
   */
  basePath?: string;
  maxChunkSize?: number;
  /** Cache-Control for completed blobs. They are content-addressed and
   * immutable. Default `public, max-age=31536000, immutable`. */
  cacheControl?: string;
}

export function createBlobStore(options: BlobStoreOptions): BlobStore {
  if (!options || typeof options.dir !== 'string' || options.dir.length === 0) {
    throw new TypeError('createBlobStore: {dir} is required');
  }
  const root = path.resolve(options.dir);
  const blobsDir = path.join(root, 'blobs');
  const uploadsDir = path.join(root, 'uploads');
  fs.mkdirSync(blobsDir, { recursive: true });
  fs.mkdirSync(uploadsDir, { recursive: true });
  const maxUploadSize = options.maxUploadSize;
  const defaultMaxChunkSize = options.maxChunkSize ?? 64 * 1024 * 1024;
  const doFsync = options.fsync ?? true;
  const cache = new Map<string, UploadMeta>();

  const blobPath = (hash: string) => path.join(blobsDir, hash.slice(0, 2), hash);
  const uploadDir = (id: string) => path.join(uploadsDir, id);
  const metaPath = (id: string) => path.join(uploadDir(id), 'meta.json');
  const partPath = (id: string) => path.join(uploadDir(id), 'data.part');

  function checkUploadId(uploadId: string): string {
    if (typeof uploadId !== 'string' || !UPLOAD_ID_RE.test(uploadId)) {
      throw new BlobError('bad_request', `invalid upload id: ${JSON.stringify(uploadId)}`);
    }
    return uploadId;
  }

  function loadMeta(uploadId: string): UploadMeta {
    checkUploadId(uploadId);
    const cached = cache.get(uploadId);
    if (cached) return cached;
    let raw: string;
    try {
      raw = fs.readFileSync(metaPath(uploadId), 'utf8');
    } catch {
      throw new BlobError('not_found', `unknown upload ${uploadId}`);
    }
    const meta = JSON.parse(raw) as UploadMeta;
    cache.set(uploadId, meta);
    return meta;
  }

  function saveMeta(meta: UploadMeta): void {
    const tmp = `${metaPath(meta.uploadId)}.tmp`;
    fs.writeFileSync(tmp, JSON.stringify(meta));
    fs.renameSync(tmp, metaPath(meta.uploadId));
    cache.set(meta.uploadId, meta);
  }

  function statusOf(meta: UploadMeta): UploadStatus {
    const status: UploadStatus = {
      uploadId: meta.uploadId,
      offset: contiguousOffset(meta.intervals),
      received: receivedBytes(meta.intervals),
      complete: meta.result !== undefined,
    };
    if (meta.name !== undefined) status.name = meta.name;
    if (meta.size !== undefined) status.size = meta.size;
    if (meta.result) {
      status.hash = meta.result.hash;
      status.ref = meta.result.ref;
      status.offset = meta.result.size;
      status.received = meta.result.size;
    }
    return status;
  }

  function hashFile(file: string): { hash: string; size: number } {
    const fd = fs.openSync(file, 'r');
    try {
      const hash = createHash('sha256');
      const buffer = Buffer.alloc(1024 * 1024);
      let size = 0;
      for (;;) {
        const read = fs.readSync(fd, buffer, 0, buffer.length, null);
        if (read === 0) break;
        hash.update(buffer.subarray(0, read));
        size += read;
      }
      return { hash: hash.digest('hex'), size };
    } finally {
      fs.closeSync(fd);
    }
  }

  const store: BlobStore = {
    createUpload(input = {}) {
      if (
        input.size !== undefined &&
        (!Number.isInteger(input.size) || input.size < 0)
      ) {
        throw new BlobError('bad_request', 'size must be a non-negative integer');
      }
      if (
        maxUploadSize !== undefined &&
        input.size !== undefined &&
        input.size > maxUploadSize
      ) {
        throw new BlobError(
          'too_large',
          `declared size ${input.size} exceeds maxUploadSize ${maxUploadSize}`,
        );
      }
      const uploadId = randomBytes(16).toString('hex');
      fs.mkdirSync(uploadDir(uploadId), { recursive: true });
      fs.writeFileSync(partPath(uploadId), Buffer.alloc(0));
      const meta: UploadMeta = {
        uploadId,
        createdAt: new Date().toISOString(),
        intervals: [],
      };
      if (input.name !== undefined) meta.name = String(input.name);
      if (input.size !== undefined) meta.size = input.size;
      saveMeta(meta);
      return uploadId;
    },

    create(input) {
      return store.createUpload(input);
    },

    writeChunk(uploadId, offset, data) {
      const meta = loadMeta(uploadId);
      if (meta.result) {
        throw new BlobError('conflict', `upload ${uploadId} is already complete`);
      }
      if (!Number.isInteger(offset) || offset < 0) {
        throw new BlobError('bad_request', 'offset must be a non-negative integer');
      }
      const buffer = Buffer.isBuffer(data) ? data : Buffer.from(data);
      const end = offset + buffer.length;
      if (meta.size !== undefined && end > meta.size) {
        throw new BlobError(
          'bad_request',
          `chunk at offset ${offset} with ${buffer.length} bytes exceeds declared size ${meta.size}`,
        );
      }
      if (maxUploadSize !== undefined && end > maxUploadSize) {
        throw new BlobError(
          'too_large',
          `chunk ending at ${end} exceeds maxUploadSize ${maxUploadSize}`,
        );
      }
      if (buffer.length > 0) {
        // Random-access write: out-of-order chunks and idempotent retries
        // of an already-received range both land correctly. Received
        // intervals (not file length) are the source of truth, so a sparse
        // file from a far-offset chunk never counts as received bytes.
        const fd = fs.openSync(partPath(uploadId), 'r+');
        try {
          fs.writeSync(fd, buffer, 0, buffer.length, offset);
          if (doFsync) fs.fsyncSync(fd);
        } finally {
          fs.closeSync(fd);
        }
        meta.intervals = mergeInterval(meta.intervals, offset, end);
        saveMeta(meta);
      }
      return statusOf(meta);
    },

    uploadStatus(uploadId) {
      return statusOf(loadMeta(uploadId));
    },

    status(uploadId) {
      return store.uploadStatus(uploadId);
    },

    completeUpload(uploadId) {
      const meta = loadMeta(uploadId);
      if (meta.result) return { ...meta.result }; // idempotent retry
      const contiguous = contiguousOffset(meta.intervals);
      const end = maxEnd(meta.intervals);
      if (meta.size !== undefined) {
        if (contiguous !== meta.size) {
          throw new BlobError(
            'conflict',
            `upload incomplete: ${contiguous} of ${meta.size} bytes received contiguously; resume from offset ${contiguous}`,
          );
        }
      } else if (contiguous !== end) {
        throw new BlobError(
          'conflict',
          `upload has gaps: ${contiguous} contiguous bytes but data extends to ${end}; resume from offset ${contiguous}`,
        );
      }
      const { hash, size } = hashFile(partPath(uploadId));
      const expected = meta.size ?? contiguous;
      if (size !== expected) {
        // File shorter than the intervals claim (e.g. truncated by hand).
        throw new BlobError(
          'conflict',
          `upload data is ${size} bytes but ${expected} were acknowledged; refusing to complete`,
        );
      }
      const dest = blobPath(hash);
      let deduped: boolean;
      if (fs.existsSync(dest)) {
        deduped = true;
        fs.rmSync(partPath(uploadId), { force: true });
      } else {
        deduped = false;
        fs.mkdirSync(path.dirname(dest), { recursive: true });
        fs.renameSync(partPath(uploadId), dest);
      }
      const result: CompleteResult = {
        ref: blobRef(hash),
        hash,
        size,
        deduped,
      };
      meta.result = result;
      saveMeta(meta);
      return { ...result };
    },

    complete(uploadId) {
      return store.completeUpload(uploadId);
    },

    abortUpload(uploadId) {
      checkUploadId(uploadId);
      cache.delete(uploadId);
      fs.rmSync(uploadDir(uploadId), { recursive: true, force: true });
    },

    get(hashOrRef) {
      const hash = parseBlobRef(hashOrRef);
      try {
        return fs.readFileSync(blobPath(hash));
      } catch {
        throw new BlobError('not_found', `unknown blob ${hash}`);
      }
    },

    exists(hashOrRef) {
      let hash: string;
      try {
        hash = parseBlobRef(hashOrRef);
      } catch {
        return false;
      }
      return fs.existsSync(blobPath(hash));
    },

    info(hashOrRef) {
      let hash: string;
      try {
        hash = parseBlobRef(hashOrRef);
      } catch {
        return null;
      }
      try {
        const stat = fs.statSync(blobPath(hash));
        return { hash, ref: blobRef(hash), size: stat.size };
      } catch {
        return null;
      }
    },

    handler(opts = {}) {
      const basePath = (opts.basePath ?? '/blobs').replace(/\/+$/, '');
      if (!basePath.startsWith('/')) {
        throw new TypeError(`basePath must start with "/", got ${JSON.stringify(opts.basePath)}`);
      }
      const maxChunkSize = opts.maxChunkSize ?? defaultMaxChunkSize;
      const cacheControl =
        opts.cacheControl ?? 'public, max-age=31536000, immutable';
      const esc = basePath.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
      // Any mount prefix before basePath is allowed, as in @geltraxgt/restless-edge.
      const uploadsRoute = new RegExp(`(?:^|.*)${esc}/uploads$`);
      const chunkRoute = new RegExp(`(?:^|.*)${esc}/uploads/([^/]+)/chunks$`);
      const completeRoute = new RegExp(`(?:^|.*)${esc}/uploads/([^/]+)/complete$`);
      const statusRoute = new RegExp(`(?:^|.*)${esc}/uploads/([^/]+)$`);
      const blobRoute = new RegExp(`(?:^|.*)${esc}/([^/]+)$`);

      return async (req, res) => {
        const sendJson = (
          status: number,
          body: unknown,
          headers: Record<string, string> = {},
        ) => {
          const payload = JSON.stringify(body);
          res.writeHead(status, {
            'Content-Type': 'application/json',
            'Content-Length': Buffer.byteLength(payload),
            ...headers,
          });
          res.end(req.method === 'HEAD' ? undefined : payload);
        };
        const sendError = (err: unknown) => {
          if (err instanceof BlobError) {
            const status =
              err.code === 'not_found'
                ? 404
                : err.code === 'conflict'
                  ? 409
                  : err.code === 'too_large'
                    ? 413
                    : 400;
            sendJson(status, { error: err.code, message: err.message });
          } else {
            sendJson(500, {
              error: 'internal',
              message: err instanceof Error ? err.message : 'internal error',
            });
          }
        };
        const readBody = (limit: number): Promise<Buffer> =>
          new Promise((resolve, reject) => {
            const parts: Buffer[] = [];
            let total = 0;
            req.on('data', (part: Buffer) => {
              total += part.length;
              if (total > limit) {
                reject(
                  new BlobError('too_large', `body exceeds ${limit} byte limit`),
                );
                req.destroy();
                return;
              }
              parts.push(part);
            });
            req.on('end', () => resolve(Buffer.concat(parts)));
            req.on('error', reject);
          });

        let url: URL;
        try {
          url = new URL(req.url ?? '/', 'http://blob.invalid');
        } catch {
          sendJson(400, { error: 'bad_request', message: 'unparseable URL' });
          return;
        }
        const pathname = url.pathname;
        const method = req.method ?? 'GET';

        try {
          let match: RegExpExecArray | null;

          if ((match = uploadsRoute.exec(pathname))) {
            if (method !== 'POST') {
              sendJson(405, { error: 'method_not_allowed' }, { Allow: 'POST' });
              return;
            }
            const raw = await readBody(64 * 1024);
            let input: CreateUploadInput = {};
            if (raw.length > 0) {
              try {
                input = JSON.parse(raw.toString('utf8')) as CreateUploadInput;
              } catch {
                throw new BlobError('bad_request', 'create upload body must be JSON');
              }
            }
            const uploadId = store.createUpload(input);
            sendJson(
              201,
              store.uploadStatus(uploadId),
              { Location: `${basePath}/uploads/${uploadId}` },
            );
            return;
          }

          if ((match = chunkRoute.exec(pathname))) {
            if (method !== 'PUT' && method !== 'PATCH') {
              sendJson(405, { error: 'method_not_allowed' }, { Allow: 'PUT, PATCH' });
              return;
            }
            const offsetParam = url.searchParams.get('offset');
            const offset =
              offsetParam === null ? NaN : Number(offsetParam);
            if (!Number.isInteger(offset) || offset < 0) {
              throw new BlobError(
                'bad_request',
                'chunk upload requires ?offset=<non-negative integer>',
              );
            }
            const body = await readBody(maxChunkSize);
            const status = store.writeChunk(
              decodeURIComponent(match[1]),
              offset,
              body,
            );
            sendJson(200, status);
            return;
          }

          if ((match = completeRoute.exec(pathname))) {
            if (method !== 'POST') {
              sendJson(405, { error: 'method_not_allowed' }, { Allow: 'POST' });
              return;
            }
            await readBody(64 * 1024).catch(() => Buffer.alloc(0));
            sendJson(200, store.completeUpload(decodeURIComponent(match[1])));
            return;
          }

          if ((match = statusRoute.exec(pathname))) {
            if (method !== 'GET') {
              sendJson(405, { error: 'method_not_allowed' }, { Allow: 'GET' });
              return;
            }
            sendJson(200, store.uploadStatus(decodeURIComponent(match[1])));
            return;
          }

          if ((match = blobRoute.exec(pathname))) {
            if (method !== 'GET' && method !== 'HEAD') {
              sendJson(405, { error: 'method_not_allowed' }, { Allow: 'GET, HEAD' });
              return;
            }
            const segment = decodeURIComponent(match[1]);
            // Accept /blobs/<hash> and /blobs/sha256:<hash>.
            const hash = parseBlobRef(
              segment.startsWith('sha256:') ? `blob:${segment}` : segment,
            );
            const info = store.info(hash);
            if (!info) {
              sendJson(
                404,
                { error: 'not_found', message: `unknown blob ${hash}` },
                { 'Cache-Control': 'no-store' },
              );
              return;
            }
            const etag = `"${hash}"`;
            const ifNoneMatch = req.headers['if-none-match'];
            if (
              typeof ifNoneMatch === 'string' &&
              ifNoneMatch
                .split(',')
                .some((c) => {
                  const tag = c.trim().replace(/^W\//, '');
                  return tag === '*' || tag === etag;
                })
            ) {
              res.writeHead(304, { ETag: etag, 'Cache-Control': cacheControl });
              res.end();
              return;
            }

            const size = info.size;
            let start = 0;
            let end = size - 1;
            let partial = false;
            const range = req.headers.range;
            if (typeof range === 'string' && size > 0) {
              const single = /^bytes=(\d*)-(\d*)$/.exec(range.trim());
              // Malformed or multi-range headers are ignored (full 200),
              // which RFC 9110 permits; a well-formed but unsatisfiable
              // single range gets a 416.
              if (single && (single[1] !== '' || single[2] !== '')) {
                if (single[1] === '') {
                  const suffix = Number(single[2]);
                  if (suffix === 0) {
                    res.writeHead(416, {
                      'Content-Range': `bytes */${size}`,
                      'Accept-Ranges': 'bytes',
                    });
                    res.end();
                    return;
                  }
                  start = Math.max(0, size - suffix);
                  end = size - 1;
                } else {
                  start = Number(single[1]);
                  end = single[2] === '' ? size - 1 : Math.min(Number(single[2]), size - 1);
                }
                if (start >= size || start > end) {
                  res.writeHead(416, {
                    'Content-Range': `bytes */${size}`,
                    'Accept-Ranges': 'bytes',
                  });
                  res.end();
                  return;
                }
                partial = true;
              }
            }

            const length = size === 0 ? 0 : end - start + 1;
            const headers: Record<string, string> = {
              'Content-Type': 'application/octet-stream',
              'Content-Length': String(length),
              ETag: etag,
              'Cache-Control': cacheControl,
              'Accept-Ranges': 'bytes',
            };
            if (partial) {
              headers['Content-Range'] = `bytes ${start}-${end}/${size}`;
            }
            res.writeHead(partial ? 206 : 200, headers);
            if (method === 'HEAD' || length === 0) {
              res.end();
              return;
            }
            const stream = fs.createReadStream(blobPath(hash), { start, end });
            stream.on('error', () => res.destroy());
            stream.pipe(res);
            return;
          }

          sendJson(404, {
            error: 'not_found',
            message: `no blob route at ${pathname}`,
          });
        } catch (err) {
          if (!res.headersSent) sendError(err);
          else res.destroy();
        }
      };
    },
  };

  return store;
}
