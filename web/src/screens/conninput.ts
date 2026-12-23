// What the connection form sends. A secret that is left out keeps the saved one; an empty one removes it.

export type Kind = "mqtt" | "kafka" | "redis";

export function toInput(form: FormData, kind: Kind): Record<string, unknown> {
  const text = (name: string) => String(form.get(name) ?? "").trim();
  const list = (name: string) => text(name).split(/[\s,]+/).filter(Boolean);
  const tls = form.has("tls");
  const username = text("username");
  const input: Record<string, unknown> = {
    name: text("name"),
    kind,
    address: list("address"),
    tls,
    username,
    mode: text("mode"),
    publish_allowlist: list("allow"),
    min_role_read: text("min_role_read"),
  };
  if (kind === "mqtt") input.mqtt_version = text("mqtt_version");
  if (kind === "kafka" && username) input.sasl_mechanism = text("sasl_mechanism");
  // Not trimmed: a password may begin or end with a space.
  const password = String(form.get("password") ?? "");
  if (password) input.password = password;
  if (tls) {
    for (const name of ["ca_pem", "cert_pem", "key_pem"]) if (text(name)) input[name] = text(name);
    if (form.has("drop_ca")) input.ca_pem = "";
    if (form.has("drop_cert")) input.cert_pem = input.key_pem = "";
  }
  return input;
}
