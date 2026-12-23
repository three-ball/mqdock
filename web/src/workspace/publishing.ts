// What the publish bar says before sending. The server checks again and decides; this mirrors
// internal/policy so that a refusal shows while typing.
export type Connection = {
  name: string;
  kind: "mqtt" | "kafka" | "redis";
  mode: string;
  publish_allowlist?: string[] | null;
  mqtt_version?: string;
  can_publish: boolean;
};

function mqttMatch(filter: string, topic: string) {
  const f = filter.split("/");
  const t = topic.split("/");
  if (topic.startsWith("$") && (f[0] === "+" || f[0] === "#")) return false;
  for (let i = 0; i < f.length; i++) {
    if (f[i] === "#") return true;
    if (i >= t.length || (f[i] !== "+" && f[i] !== t[i])) return false;
  }
  return f.length === t.length;
}

/** Go's path.Match: '*' and '?' stop at a '/'. A pattern that cannot be read matches nothing. */
function globMatch(pattern: string, topic: string) {
  const source = pattern.replace(/\\(.)|(\*)|(\?)|(\[\^?[^\]]*\])|([.+^${}()|\]\\[])/g, (_, escaped, star, one, set, special) =>
    escaped ? `\\${escaped}` : star ? "[^/]*" : one ? "[^/]" : (set ?? `\\${special}`),
  );
  try {
    return new RegExp(`^${source}$`).test(topic);
  } catch {
    return false;
  }
}

export function check(c: Connection, topic: string): { ok: boolean; text: string } {
  const no = (text: string) => ({ ok: false, text });
  if (c.mode !== "read-write") return no(`${c.name} is read-only.`);
  if (!c.can_publish) return no(`Your role cannot publish to ${c.name}.`);
  if (!topic) return no("Enter a topic");
  if (c.kind === "mqtt" && /[+#]/.test(topic)) return no("Publish topics cannot contain + or #");
  // A Kafka topic name has no '/', so the server refuses one outright.
  const match = c.kind === "mqtt" ? mqttMatch : c.kind === "redis" ? globMatch : (p: string, t: string) => !t.includes("/") && globMatch(p, t);
  const rule = c.publish_allowlist?.find((p) => match(p, topic));
  if (rule) return { ok: true, text: `Allowed by ${rule}` };
  return no(c.publish_allowlist?.length ? `Blocked. Allowed: ${c.publish_allowlist.join(", ")}` : "Blocked. Nothing is on the publish allowlist.");
}

export type Header = { key: string; value: string };

/** The rows as the API takes them. An untouched row is left out. */
export function toHeaders(rows: Header[]): { name: string; value: string }[] {
  return rows
    .filter((r) => r.key.trim() || r.value)
    .map((r) => {
      if (!r.key.trim()) throw new Error(`The header with the value "${r.value}" has no key.`);
      return { name: r.key.trim(), value: r.value };
    });
}
