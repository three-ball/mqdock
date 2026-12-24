// A first draft of a flow from the path of a followed value: publish what the first source
// saw, expect the rest. No React here, so that it can be tested.
import { readable, type MessageRow } from "./buffer.ts";

type Watched = { id: number; connection: string; kind: "mqtt" | "kafka" | "redis"; topic: string };

const uuid = /[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const q = (s: string) => JSON.stringify(s); // a JSON string is a YAML string

/** The JSONPath and value of the first text or number in doc that holds the needle. */
function find(doc: unknown, needle: string, path = "$"): [string, string | number] | null {
  if (typeof doc === "string") return doc.includes(needle) ? [path, doc] : null;
  // Larger numbers have already lost digits here.
  if (typeof doc === "number") return Number.isSafeInteger(doc) && String(doc) === needle ? [path, doc] : null;
  if (typeof doc !== "object" || doc === null) return null;
  for (const [name, value] of Object.entries(doc)) {
    const step = Array.isArray(doc) ? `[${name}]` : /^[^.[\]*]+$/.test(name) ? `.${name}` : name.includes('"') ? null : `["${name}"]`;
    const found = step && find(value, needle, path + step);
    if (found) return found;
  }
  return null;
}

function json(text: string): unknown {
  try {
    return JSON.parse(text);
  } catch {
    return undefined;
  }
}

export function flowFromPath(hops: MessageRow[], sources: Watched[], needle: string): { yaml: string } | { error: string } {
  const source = (r: MessageRow) => sources.find((s) => s.id === r.source)!;
  const [first, ...rest] = hops;
  const sent = first.message;
  const headers = (sent.headers ?? []).filter((h) => h.value.text !== undefined);
  if (sent.value.text === undefined || first.truncated) return { error: "The first message is binary or cut off, so it cannot be published from a flow." };
  if (sent.topic.startsWith("__key")) return { error: "The path starts at a Redis key event, which nobody publishes." };
  // A flow fills {{...}} in: copied from a message, that could pull in something else.
  if ([sent.topic, sent.value.text, sent.key?.text ?? "", ...headers.flatMap((h) => [h.name, h.value.text!])].some((s) => s.includes("{{")))
    return { error: "The first message contains {{, which a flow would read as a variable. Write this flow by hand." };

  // A UUID is made anew for each run, so that runs never answer each other.
  const fresh = uuid.test(needle);
  const fill = (s: string) => q(fresh ? s.replaceAll(needle, "{{id}}") : s);
  const taken = new Set<string>();
  const stepID = (topic: string) => {
    const base = topic.split(/[./:]/).filter((p) => p && !/^v\d+$/.test(p)).pop()?.replace(/[^\w-]/g, "") || "step";
    let id = base;
    for (let n = 2; taken.has(id); n++) id = `${base}-${n}`;
    taken.add(id);
    return id;
  };

  const out = [
    "# Made from the followed path. Read it before saving: a run publishes the first message again.",
    `name: ${q(`path-${stepID(sent.topic)}-${new Date(first.at).toISOString().slice(11, 19).replaceAll(":", "")}`)}`,
  ];
  taken.clear();
  if (fresh) out.push("vars:", `  id: ${q(needle.replace(uuid, "{{uuid}}"))}`);
  else out.push(`# Every run sends ${needle.replace(/\s/g, " ")} again. Put it in vars if it has to be new each time.`);
  const s = source(first);
  out.push("steps:", `  - id: ${stepID(sent.topic)}`, "    publish:", `      conn: ${q(s.connection)}`, `      topic: ${fill(sent.topic)}`);
  if (s.kind === "kafka" && sent.key?.text !== undefined) out.push(`      key: ${fill(sent.key.text)}`);
  if (s.kind === "mqtt") out.push(`      qos: ${sent.qos ?? 1}`);
  if (headers.length) out.push(`      headers: { ${headers.map((h) => `${fill(h.name)}: ${fill(h.value.text!)}`).join(", ")} }`);
  out.push(`      payload: ${fill(sent.value.text)}`);

  for (const hop of rest) {
    const { connection, kind } = source(hop);
    const m = hop.message;
    let match = "";
    const text = readable(m);
    const found = text === undefined ? null : find(json(text), needle);
    const header = m.headers?.find((h) => h.value.text?.includes(needle));
    if (kind === "kafka" && m.key?.text?.includes(needle)) match = `{ key: ${fill(m.key.text)} }`;
    else if (found) match = `{ jsonpath: { ${q(found[0])}: ${typeof found[1] === "number" ? found[1] : fill(found[1])} } }`;
    else if (header && kind !== "redis") match = `{ header: { ${q(header.name)}: ${fill(header.value.text!)} } }`;
    if (!match && !m.topic.includes(needle)) {
      // Without a match the step would take any message there, and prove nothing.
      out.push(`# Left out: ${connection} ${m.topic.replace(/\s/g, " ")}, nothing there picks this message out.`);
      continue;
    }
    out.push(`  - id: ${stepID(m.topic)}`, "    expect:", `      conn: ${q(connection)}`, `      topic: ${fill(m.topic)}`);
    if (match) out.push(`      match: ${match}`);
    // Three times what it took this once, and never less than two seconds.
    out.push(`      within: ${Math.max(2, Math.ceil(((hop.at - first.at) * 3) / 1000))}s`);
  }
  const slowest = Math.ceil(((hops[hops.length - 1].at - first.at) * 3) / 1000);
  out.push(`timeout: ${Math.min(300, Math.max(30, slowest + 10))}s`, "");
  return { yaml: out.join("\n") };
}
