import assert from "node:assert/strict";
import { test } from "node:test";
import { highlight } from "./highlight.ts";

test("colours JSON without changing it", () => {
  const json = JSON.stringify({ a: 'say "x: 1" true', n: -1.5e-7, b: [true, null] }, null, 2);
  const pieces = highlight(json);
  assert.equal(pieces.map((p) => p.text).join(""), json);
  const of = (kind: string) => pieces.filter((p) => p.kind === kind).map((p) => p.text);
  assert.deepEqual(of("key"), ['"a"', '"n"', '"b"']);
  assert.deepEqual(of("string"), ['"say \\"x: 1\\" true"']);
  assert.deepEqual(of("number"), ["-1.5e-7"]);
  assert.deepEqual(of("literal"), ["true", "null"]);
});
