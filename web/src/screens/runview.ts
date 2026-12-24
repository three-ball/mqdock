// Turns a flow and one of its runs into what the screen draws.

export type FlowStep = { id: string; kind: "publish" | "expect" | "wait"; conn?: string; topic?: string; key?: boolean; within_ms?: number; wait_ms?: number };
export type RunStep = { id: string; kind: string; conn?: string; status: string; latency_ms?: number; error?: string; message?: Record<string, unknown> };
export type RunSummary = { id: string; flow_id: number; username: string; status: string; started_at: string; duration_ms: number };

export type Column = { conn: string; topic: string; ids: string[] };

/** The places a flow touches (a topic or key of a connection), in the order it first does: the columns of the diagram. */
export function path(steps: FlowStep[]) {
  const columns: Column[] = [];
  for (const { id, conn, topic = "" } of steps) {
    if (!conn) continue;
    const found = columns.find((c) => c.conn === conn && c.topic === topic);
    if (found) found.ids.push(id);
    else columns.push({ conn, topic, ids: [id] });
  }
  return columns;
}

/** How far the message got: the column of each passed step, in time order, without repeats in a row. */
export function hops(columns: Column[], run: RunStep[] = []) {
  const reached = run
    .filter((s) => s.status === "passed")
    // A publish's latency is the broker's answer, not the message's way: it starts the clock.
    .map((s) => ({ column: columns.findIndex((c) => c.ids.includes(s.id)), at: s.kind === "publish" ? 0 : (s.latency_ms ?? 0) }))
    .filter((h) => h.column >= 0)
    .sort((a, b) => a.at - b.at);
  return reached.filter((h, i) => h.column !== reached[i - 1]?.column);
}

/** Median duration of the passed runs, or null. */
export function median(runs: RunSummary[]) {
  const times = runs.filter((r) => r.status === "passed").map((r) => r.duration_ms).sort((a, b) => a - b);
  if (!times.length) return null;
  const middle = Math.floor(times.length / 2);
  return times.length % 2 ? times[middle] : Math.round((times[middle - 1] + times[middle]) / 2);
}
