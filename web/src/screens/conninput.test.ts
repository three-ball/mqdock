import assert from "node:assert/strict";
import { test } from "node:test";
import { toInput } from "./conninput.ts";

const form = (fields: Record<string, string>) => {
  const data = new FormData();
  for (const [name, value] of Object.entries(fields)) data.set(name, value);
  return data;
};

test("empty secrets are left out, so the saved ones stay", () => {
  const input = toInput(form({ name: " k ", address: "a:1, b:2", username: "app", sasl_mechanism: "plain", password: "", tls: "on", key_pem: "" }), "kafka");
  assert.deepEqual(input.address, ["a:1", "b:2"]);
  assert.equal(input.name, "k");
  assert.equal(input.sasl_mechanism, "plain");
  for (const secret of ["password", "ca_pem", "cert_pem", "key_pem", "mqtt_version"]) assert.ok(!(secret in input), secret);
});

test("removing sends an empty value, and no TLS sends no PEM", () => {
  const input = toInput(form({ address: "a:1", tls: "on", drop_cert: "on", ca_pem: "x", drop_ca: "on" }), "mqtt");
  assert.deepEqual([input.ca_pem, input.cert_pem, input.key_pem], ["", "", ""]);
  const plain = toInput(form({ address: "a:1", ca_pem: "x", password: " p " }), "mqtt");
  assert.ok(!("ca_pem" in plain));
  assert.equal(plain.password, " p ");
});
