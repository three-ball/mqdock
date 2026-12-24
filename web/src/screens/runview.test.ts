import assert from "node:assert/strict";
import { test } from "node:test";
import { hops, median, path, type FlowStep, type RunStep, type RunSummary } from "./runview.ts";

const flow: FlowStep[] = [
  { id: "send", kind: "publish", conn: "emqx" },
  { id: "pause", kind: "wait" },
  { id: "in", kind: "expect", conn: "kafka" },
  { id: "echo", kind: "expect", conn: "emqx" },
];

test("the path a run took", () => {
  const columns = path(flow);
  assert.deepEqual(columns.map((c) => c.conn), ["emqx", "kafka"]);
  const run: RunStep[] = [
    { id: "send", kind: "publish", conn: "emqx", status: "passed", latency_ms: 40 },
    { id: "in", kind: "expect", conn: "kafka", status: "passed", latency_ms: 9 },
    { id: "echo", kind: "expect", conn: "emqx", status: "passed", latency_ms: 2 },
  ];
  assert.deepEqual(hops(columns, run), [{ column: 0, at: 0 }, { column: 1, at: 9 }]);
  run[2].status = "failed";
  run[1].status = "failed";
  assert.deepEqual(hops(columns, run), [{ column: 0, at: 0 }]);
});

test("a request and its reply on one broker are two places", () => {
  const columns = path([
    { id: "send", kind: "publish", conn: "emqx", topic: "d/sub" },
    { id: "reply", kind: "expect", conn: "emqx", topic: "d/pub" },
  ]);
  assert.deepEqual(columns.map((c) => c.topic), ["d/sub", "d/pub"]);
  const run: RunStep[] = [
    { id: "send", kind: "publish", status: "passed", latency_ms: 90 },
    { id: "reply", kind: "expect", status: "passed", latency_ms: 99 },
  ];
  assert.deepEqual(hops(columns, run), [{ column: 0, at: 0 }, { column: 1, at: 99 }]);
});

test("median of the passed runs", () => {
  const run = (status: string, duration_ms: number) => ({ status, duration_ms }) as RunSummary;
  assert.equal(median([run("passed", 30), run("failed", 1), run("passed", 10)]), 20);
  assert.equal(median([run("failed", 1)]), null);
});
