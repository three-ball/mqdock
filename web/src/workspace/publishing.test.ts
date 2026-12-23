import assert from "node:assert/strict";
import { test } from "node:test";
import { check, toHeaders, type Connection } from "./publishing.ts";

const c = (kind: "mqtt" | "kafka", allow: string[]): Connection => ({ name: "x", kind, mode: "read-write", publish_allowlist: allow, can_publish: true });

test("allowlist, as the server reads it", () => {
  const kafka = c("kafka", ["mqdock-test*", "test.*"]);
  assert.ok(check(kafka, "mqdock-test-ui").ok);
  assert.ok(check(kafka, "test.a").ok);
  assert.ok(!check(kafka, "testxa").ok, "a dot is only a dot");
  assert.ok(!check(kafka, "device.telemetry").ok);
  const mqtt = c("mqtt", ["test/#", "a/+/c"]);
  assert.ok(check(mqtt, "test/x/y").ok);
  assert.ok(check(mqtt, "a/b/c").ok);
  assert.ok(!check(mqtt, "a/b/d").ok);
  assert.ok(!check(mqtt, "test/+").ok);
  assert.ok(!check({ ...mqtt, mode: "read-only" }, "test/a").ok);
});

test("headers", () => {
  const rows = [{ key: " a ", value: "1" }, { key: "", value: "" }, { key: "b", value: "" }];
  assert.deepEqual(toHeaders(rows), [{ name: "a", value: "1" }, { name: "b", value: "" }]);
  assert.throws(() => toHeaders([{ key: " ", value: "x" }]));
});

test("redis patterns stop at a slash but allow one", () => {
  const redis: Connection = { name: "r", kind: "redis", mode: "read-write", publish_allowlist: ["test:*", "a/*"], can_publish: true };
  assert.ok(check(redis, "test:alerts").ok);
  assert.ok(check(redis, "a/b").ok);
  assert.ok(!check(redis, "a/b/c").ok);
});
