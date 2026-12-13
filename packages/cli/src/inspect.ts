import { readFileSync } from 'node:fs';

export interface Frame {
  type?: string;
  [key: string]: unknown;
}

/**
 * Parse a JSONL frame log. Lines may be bare frames or frame-log
 * wrappers `{ts, dir, sessionId?, frame}` (what `restless tail --log`
 * and the server debug `/frames` export write); wrappers are unwrapped.
 */
export function parseLog(text: string): { frames: (Frame | null)[]; badLines: number[] } {
  const frames: (Frame | null)[] = [];
  const badLines: number[] = [];
  text.split('\n').forEach((line, i) => {
    if (!line.trim()) return;
    try {
      const parsed = JSON.parse(line) as Frame;
      const inner = (parsed as { frame?: unknown }).frame;
      frames.push(
        inner && typeof inner === 'object' && !Array.isArray(inner)
          ? (inner as Frame)
          : parsed,
      );
    } catch {
      frames.push(null);
      badLines.push(i + 1);
    }
  });
  return { frames, badLines };
}

/** `tasks[0].done`, `count`, `$` for the root. */
export function formatPath(path: unknown): string {
  if (!Array.isArray(path) || path.length === 0) return '$';
  let out = '';
  for (const seg of path) {
    if (typeof seg === 'number') out += `[${seg}]`;
    else out += out ? `.${String(seg)}` : String(seg);
  }
  return out;
}

interface PatchOpLike {
  op?: string;
  path?: unknown;
  value?: unknown;
  index?: number;
  deleteCount?: number;
  items?: unknown[];
}

/**
 * Pretty-print a Restless patch, one op per line:
 *   ~ tasks[0].done = true        (set)
 *   - tasks[1]                    (delete)
 *   + tasks[2..] += [{...}]       (splice insert; `-N` when replacing)
 */
export function formatPatch(patch: unknown): string[] {
  if (!Array.isArray(patch)) return [`? patch=${brief(patch)}`];
  if (patch.length === 0) return ['(no changes)'];
  return (patch as PatchOpLike[]).map((op) => {
    const path = formatPath(op.path);
    switch (op.op) {
      case 'set':
        return `~ ${path} = ${brief(op.value, 160)}`;
      case 'delete':
        return `- ${path}`;
      case 'splice': {
        const items = Array.isArray(op.items) ? op.items : [];
        const removed = op.deleteCount ?? 0;
        const at = `${path}[${op.index ?? 0}]`;
        if (removed > 0 && items.length === 0) return `- ${at} (-${removed} item${removed === 1 ? '' : 's'})`;
        if (removed > 0) return `~ ${at} (-${removed} +${items.length}) = ${brief(items, 160)}`;
        return `+ ${at} += ${brief(items, 160)}`;
      }
      default:
        return `? ${brief(op, 160)}`;
    }
  });
}

function brief(value: unknown, max = 100): string {
  if (value === undefined) return '';
  const text = typeof value === 'string' ? value : JSON.stringify(value);
  return text.length > max ? text.slice(0, max - 1) + '…' : text;
}

export function formatFrame(frame: Frame, index: number): string {
  const parts = [`#${index + 1}`, String(frame.type ?? 'unknown')];
  if (frame.id !== undefined) parts.push(`id=${brief(frame.id, 24)}`);
  if (frame.seq !== undefined) parts.push(`seq=${frame.seq}`);
  if (frame.query !== undefined) parts.push(`query=${brief(frame.query, 40)}`);
  if (frame.name !== undefined) parts.push(`name=${brief(frame.name, 40)}`);
  if (frame.sessionId !== undefined) parts.push(`session=${brief(frame.sessionId, 24)}`);
  if (frame.resumed !== undefined) parts.push(`resumed=${frame.resumed}`);
  if (frame.code !== undefined) parts.push(`code=${frame.code}`);
  if (frame.message !== undefined) parts.push(brief(frame.message, 80));
  if (frame.args !== undefined) parts.push(`args=${brief(frame.args)}`);
  if (frame.data !== undefined) parts.push(`data=${brief(frame.data)}`);
  if (frame.patch !== undefined) parts.push(`patch=${brief(frame.patch)}`);
  if (frame.result !== undefined) parts.push(`result=${brief(frame.result)}`);
  return parts.join(' ');
}

export function cmdInspect(file: string | undefined): number {
  if (!file) {
    console.error('usage: restless inspect <logfile>');
    return 1;
  }
  let text: string;
  try {
    text = readFileSync(file, 'utf8');
  } catch (err) {
    console.error(`error: cannot read ${file}: ${(err as Error).message}`);
    return 1;
  }
  const { frames, badLines } = parseLog(text);
  const counts = new Map<string, number>();
  frames.forEach((frame, i) => {
    if (frame === null) {
      console.log(`#${i + 1} <invalid JSON line>`);
      return;
    }
    console.log(formatFrame(frame, i));
    if (frame.type === 'diff' && frame.patch !== undefined) {
      for (const line of formatPatch(frame.patch)) console.log(`    ${line}`);
    }
    const type = String(frame.type ?? 'unknown');
    counts.set(type, (counts.get(type) ?? 0) + 1);
  });
  const summary = [...counts.entries()].map(([t, n]) => `${t}=${n}`).join(' ');
  console.log(`--- ${frames.length} frame(s)${summary ? ' ' + summary : ''}` +
    (badLines.length ? `; invalid JSON on line(s) ${badLines.join(', ')}` : ''));
  return badLines.length ? 1 : 0;
}
