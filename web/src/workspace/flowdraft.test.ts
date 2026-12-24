import assert from "node:assert/strict";
import test from "node:test";
import type { MessageRow } from "./buffer.ts";
import { flowFromPath } from "./flowdraft.ts";

const id = "exec-0b6f2a10-1111-4222-8333-944455556666";
const row = (source: number, at: number, topic: string, value: string, key?: string): MessageRow => ({
  kind: "message",
  seq: source,
  source,
  at,
  size: value.length,
  truncated: false,
  message: { received_at: "", topic, value: { text: value }, ...(key && { key: { text: key } }) },
});
const sources = [
  { id: 1, connection: "kafka", kind: "kafka" as const, topic: "in.v1" },
  { id: 2, connection: "emqx", kind: "mqtt" as const, topic: "dev/+" },
  { id: 3, connection: "redis", kind: "redis" as const, topic: "events" },
];

const yaml = (hops: MessageRow[], needle = id) => {
  const got = flowFromPath(hops, sources, needle);
  assert.ok("yaml" in got, JSON.stringify(got));
  return got.yaml;
};

test("publishes the first message and expects the others, with a new id each run", () => {
  const out = yaml([row(1, 0, "in.v1", `{"mac":"02"}`, id), row(2, 1500, "dev/req", `{"data":[{"ref":"${id}"}]}`)]);
  assert.match(out, /id: "exec-\{\{uuid\}\}"/);
  assert.match(out, /key: "\{\{id\}\}"/);
  assert.match(out, /match: \{ jsonpath: \{ "\$\.data\[0\]\.ref": "\{\{id\}\}" \} \}\n {6}within: 5s/);
  assert.ok(!out.includes(id), "the old id is still there");
});

test("leaves out a step that nothing tells apart", () => {
  const out = yaml([row(1, 0, "in.v1", "{}", id), row(3, 9, "events", `exec:${id}`)]);
  assert.match(out, /# Left out: redis events/);
  assert.equal(out.match(/expect:/), null);
});

test("refuses what a flow would read as a variable", () => {
  assert.ok("error" in flowFromPath([row(1, 0, "in.v1", `{"x":"{{env.HOME}}"}`, id)], sources, id));
});
