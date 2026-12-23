import assert from "node:assert/strict";
import { test } from "node:test";
import { describe, since } from "./entry.ts";

test("an entry's detail in words", () => {
  assert.equal(describe({ size: 3, sha256: "0123456789abcdef", retain: true }), "sha256 01234567…, retained");
  assert.equal(describe({ role: "editor", disabled: false, password: "changed" }), "role editor, enabled, password changed");
  assert.equal(describe({ ok: false }), "failed");
  assert.equal(describe(), "");
});

test("where a period starts", () => {
  const now = new Date(2026, 11, 23, 15, 30);
  assert.equal(since("today", now), new Date(2026, 11, 23).toISOString());
  assert.equal(since("week", now), new Date(2026, 11, 16, 15, 30).toISOString());
  assert.equal(since("all", now), null);
});
