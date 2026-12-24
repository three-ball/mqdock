// Following one value from broker to broker. No React here, so that it can be tested.
import { contains, textOf, type MessageRow, type Row } from "./buffer.ts";

export const isMessage = (r: Row): r is MessageRow => r.kind === "message";

/**
 * The first place each source saw the value, in time order. With a matching row selected, it is
 * the sighting of each source closest to that row, so a value that repeats can be read per round.
 */
export function trace(rows: Row[], sources: number[], needle: string, anchor?: MessageRow | null): MessageRow[] {
  if (!needle) return [];
  const near = anchor && contains(anchor.message, needle) ? anchor : null;
  const found = new Map<number, MessageRow>();
  for (const r of rows) {
    if (!isMessage(r) || !sources.includes(r.source) || !contains(r.message, needle)) continue;
    const best = found.get(r.source);
    if (!best || (near && Math.abs(r.at - near.at) < Math.abs(best.at - near.at))) found.set(r.source, r);
  }
  if (near && sources.includes(near.source)) found.set(near.source, near);
  return [...found.values()].sort((a, b) => a.at - b.at || a.seq - b.seq);
}

/**
 * The sources in the order the followed message reached them. One that never saw it keeps its
 * place: not seeing it says nothing about where it belongs.
 */
export function byPath(sources: number[], hops: { source: number }[]): number[] {
  const path = hops.map((h) => h.source).filter((id) => sources.includes(id));
  let next = 0;
  return sources.map((id) => (path.includes(id) ? path[next++] : id));
}

export const duration = (ms: number) => (ms < 1000 ? `${Number(ms.toFixed(1))} ms` : `${(ms / 1000).toFixed(1)} s`);

export function summary(hops: MessageRow[], sources: { id: number; topic: string }[]): string {
  if (!hops.length) return "No message contains this value yet";
  const missing = sources.filter((s) => !hops.some((h) => h.source === s.id));
  if (missing.length)
    return `Reached ${hops.length} of ${sources.length}, not seen on ${missing.length > 1 ? `${missing.length} sources` : missing[0].topic}`;
  if (sources.length === 1) return "Seen on this source";
  return `Reached all ${sources.length} in ${duration(hops[hops.length - 1].at - hops[0].at)}`;
}

type Watched = { id: number; kind: "mqtt" | "kafka" | "redis"; topic: string };

/** What identifies a message across brokers: a Kafka key, or what an MQTT wildcard matched. */
function ids(r: MessageRow, s: Watched): string[] {
  if (s.kind === "kafka") return r.message.key?.text ? [r.message.key.text] : [];
  if (s.kind === "redis") {
    // What each * of the pattern matched.
    if (!s.topic.includes("*")) return [];
    const literal = (part: string) => part.replace(/[.+?^${}()|[\]\\]/g, "\\$&");
    return new RegExp(`^${s.topic.split("*").map(literal).join("(.*)")}$`).exec(r.message.topic)?.slice(1) ?? [];
  }
  const filter = s.topic.split("/");
  const rest = filter.indexOf("#");
  return r.message.topic.split("/").filter((_, i) => filter[i] === "+" || (rest >= 0 && i >= rest));
}

/** For each neighbouring pair of sources, whether their latest messages share an id. */
export function linked(rows: Row[], sources: Watched[]): boolean[] {
  const seen = sources.map((s) => {
    const set = new Set<string>();
    for (let i = rows.length - 1, n = 0; i >= 0 && n < 200; i--) {
      const r = rows[i];
      if (!isMessage(r) || r.source !== s.id) continue;
      ids(r, s).forEach((v) => set.add(v));
      n++;
    }
    return set;
  });
  return seen.slice(1).map((b, i) => [...b].some((v) => seen[i].has(v)));
}

/**
 * How many grey lanes join two neighbours: more traffic, more lines. While a value is followed,
 * "crowd" says other messages are about too, and they need lanes beside the followed one.
 */
export function laneCount(shared: boolean, crowd: boolean, rateA: number, rateB: number): number {
  if (crowd) return Math.min(21, 7 + Math.max(rateA, rateB));
  return shared ? Math.max(1, Math.min(21, Math.round(Math.min(rateA, rateB) / 2))) : 0;
}

/** The name a message goes by in the table. */
export const nameOf = (r: MessageRow) => (r.message.key ? textOf(r.message.key) || "Binary key" : r.message.topic);
