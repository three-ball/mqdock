import assert from "node:assert/strict";
import { test } from "node:test";
import { Buffer, contains, limits, preview, type Message } from "./buffer.ts";

const message = (value: string): Message => ({ received_at: "", topic: "a/b", value: { text: value } });
const add = (b: Buffer, source: number, at: number, value = "x") =>
  b.add({ kind: "message", source, at, message: message(value), size: value.length, truncated: false });
const times = (b: Buffer) => b.rows.map((r) => `${r.source}@${r.at}`).join(" ");

test("rows are ordered by time, ties by arrival", () => {
  const b = new Buffer();
  add(b, 1, 10);
  add(b, 2, 30);
  add(b, 1, 20);
  add(b, 2, 20);
  assert.equal(times(b), "1@10 1@20 2@20 2@30");
});

test("each source keeps its newest, by count and by size", () => {
  const b = new Buffer();
  add(b, 2, 0);
  for (let i = 1; i <= limits.messages + 3; i++) add(b, 1, i);
  assert.equal(b.rows.length, limits.messages + 1);
  assert.equal(b.dropped, 3);
  assert.equal(b.rows[0].source, 2, "a quiet source is not pushed out by a busy one");
  assert.equal(b.rows[1].at, 4);

  const big = new Buffer();
  const half = "y".repeat(limits.chars / 2);
  for (let i = 0; i < 4; i++) add(big, 1, i, half);
  assert.equal(times(big), "1@2 1@3");
  assert.equal(big.dropped, 2);
});

test("removing and clearing", () => {
  const b = new Buffer();
  add(b, 1, 1);
  add(b, 2, 2);
  b.add({ kind: "note", source: 1, at: 3, text: "gone", bad: true });
  b.removeSource(1);
  assert.equal(times(b), "2@2");
  b.clear();
  assert.equal(b.rows.length, 0);
});

test("preview and filter", () => {
  assert.equal(preview(message('{\n  "rssi": -5\n}')), '{ "rssi": -5 }');
  assert.equal(preview({ ...message(""), value: { base64: "AAE=" } }), "Binary payload");
  assert.ok(contains(message("Hello"), "hell"));
  assert.ok(contains(message(""), "A/B"));
  assert.ok(!contains(message("x"), "y"));
});
