import { readFileSync } from 'node:fs';

export interface Frame {
  type?: string;
  [key: string]: unknown;
}

export function parseLog(text: string): { frames: (Frame | null)[]; badLines: number[] } {
  const frames: (Frame | null)[] = [];
  const badLines: number[] = [];
  text.split('\n').forEach((line, i) => {
    if (!line.trim()) return;
    try {
      frames.push(JSON.parse(line) as Frame);
    } catch {
      frames.push(null);
      badLines.push(i + 1);
    }
  });
  return { frames, badLines };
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
    const type = String(frame.type ?? 'unknown');
    counts.set(type, (counts.get(type) ?? 0) + 1);
  });
  const summary = [...counts.entries()].map(([t, n]) => `${t}=${n}`).join(' ');
  console.log(`--- ${frames.length} frame(s)${summary ? ' ' + summary : ''}` +
    (badLines.length ? `; invalid JSON on line(s) ${badLines.join(', ')}` : ''));
  return badLines.length ? 1 : 0;
}
