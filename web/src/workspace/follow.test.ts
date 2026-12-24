import assert from "node:assert/strict";
import { test } from "node:test";
import { Buffer, type MessageRow } from "./buffer.ts";
import { byPath, laneCount, linked, summary, trace } from "./follow.ts";

const sources = [
  { id: 1, kind: "mqtt" as const, topic: "test/device/+/telemetry" },
  { id: 2, kind: "kafka" as const, topic: "device.telemetry" },
];
function add(b: Buffer, source: number, at: number, topic: string, key?: string) {
  b.add({ kind: "message", source, at, size: 1, truncated: false, message: { received_at: "", topic, key: key ? { text: key } : undefined, value: { text: "{}" } } });
}

test("follow takes the first sighting, or the round of the selected row", () => {
  const b = new Buffer();
  add(b, 1, 10, "test/device/aa/telemetry");
  add(b, 2, 14, "device.telemetry", "aa");
  add(b, 1, 100, "test/device/aa/telemetry");
  add(b, 2, 109, "device.telemetry", "aa");
  const at = (hops: MessageRow[]) => hops.map((h) => h.at);
  assert.deepEqual(at(trace(b.rows, [1, 2], "aa")), [10, 14]);
  assert.deepEqual(at(trace(b.rows, [1, 2], "aa", b.rows[2] as MessageRow)), [100, 109]);
  assert.deepEqual(trace(b.rows, [1, 2], ""), []);
  assert.equal(summary(trace(b.rows, [1, 2], "aa"), sources), "Reached all 2 in 4 ms");
  assert.equal(summary(trace(b.rows, [1, 2], "test/device"), sources), "Reached 1 of 2, not seen on device.telemetry");
  assert.equal(summary([], sources), "No message contains this value yet");
});

test("neighbours are linked by the Kafka key and the wildcard level", () => {
  const b = new Buffer();
  add(b, 1, 1, "test/device/aa/telemetry");
  add(b, 2, 2, "device.telemetry", "bb");
  assert.deepEqual(linked(b.rows, sources), [false]);
  add(b, 2, 3, "device.telemetry", "aa");
  assert.deepEqual(linked(b.rows, sources), [true]);
});

test("other traffic gets lanes beside the followed one", () => {
  assert.equal(laneCount(false, false, 9, 9), 0);
  assert.equal(laneCount(true, false, 1, 0), 1);
  // Quiet, or not sharing an id: the crowd still shows.
  assert.equal(laneCount(true, true, 1, 0), 8);
  assert.equal(laneCount(false, true, 0, 0), 7);
  assert.equal(laneCount(true, true, 400, 3), 21);
});

test("columns sort by the way of the followed message", () => {
  const hops = (...ids: number[]) => ids.map((source) => ({ source }));
  assert.deepEqual(byPath([1, 2, 3, 4], hops(1, 4, 2, 3)), [1, 4, 2, 3]);
  // 2 never saw it and stays where it is.
  assert.deepEqual(byPath([1, 2, 3, 4], hops(4, 3, 1)), [4, 2, 3, 1]);
  assert.deepEqual(byPath([1, 2], hops()), [1, 2]);
});
