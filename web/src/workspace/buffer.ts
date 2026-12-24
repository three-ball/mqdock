// The messages of the workspace: one list for all sources, ordered by the time mqdock
// received them. No React and no browser here, so that it can be tested on its own.

export type Bytes = { text?: string; base64?: string };

export type Message = {
  received_at: string;
  broker_time?: string;
  topic: string;
  partition?: number;
  offset?: number;
  qos?: number;
  retained?: boolean;
  key?: Bytes;
  headers?: { name: string; value: Bytes }[];
  content_type?: string;
  correlation_data?: Bytes;
  value: Bytes;
  decoded?: string; // the value as JSON, where the topic has a schema
  decoded_as?: string;
  decode_error?: string;
};

type Common = { seq: number; source: number; at: number };
export type MessageRow = Common & { kind: "message"; message: Message; size: number; truncated: boolean };
export type NoteRow = Common & { kind: "note"; text: string; bad: boolean };
export type Row = MessageRow | NoteRow;

/** What one source keeps, by count and by the characters of its payloads. */
export const limits = { messages: 5000, chars: 32 << 20 };

const chars = (m: Message) => (m.value.text?.length ?? m.value.base64?.length ?? 0) + (m.decoded?.length ?? 0);

export class Buffer {
  rows: Row[] = [];
  /** Messages that are gone for good: evicted here, or never sent by the server. */
  dropped = 0;
  private held = new Map<number, { messages: number; chars: number }>();
  private seq = 0;

  get lastSeq() {
    return this.seq;
  }

  add(row: Omit<MessageRow, "seq"> | Omit<NoteRow, "seq">) {
    const full = { ...row, seq: ++this.seq } as Row;
    // Sources arrive nearly in order, so the place is at or close to the end.
    let i = this.rows.length;
    while (i > 0 && this.rows[i - 1].at > full.at) i--;
    this.rows.splice(i, 0, full);
    if (full.kind === "message") this.count(full, 1);
  }

  private count(row: MessageRow, sign: 1 | -1) {
    const h = this.held.get(row.source) ?? { messages: 0, chars: 0 };
    h.messages += sign;
    h.chars += sign * chars(row.message);
    this.held.set(row.source, h);
    while (sign > 0 && h.messages > 1 && (h.messages > limits.messages || h.chars > limits.chars)) {
      const oldest = this.rows.findIndex((r) => r.kind === "message" && r.source === row.source);
      const [gone] = this.rows.splice(oldest, 1);
      this.count(gone as MessageRow, -1);
      this.dropped++;
    }
  }

  removeSource(source: number) {
    this.rows = this.rows.filter((r) => r.source !== source);
    this.held.delete(source);
    if (this.held.size === 0) this.dropped = 0;
  }

  clear() {
    this.rows = [];
    this.held.clear();
    this.dropped = 0;
  }
}

/** Binary payloads cannot be searched or previewed as text. */
export const textOf = (b?: Bytes) => b?.text ?? "";

/** The payload as a person reads it: decoded by its schema, or the text itself. */
export const readable = (m: Message) => m.decoded ?? m.value.text;

/** One line of a payload for a table cell. */
export function preview(m: Message): string {
  const text = readable(m);
  if (text === undefined) return "Binary payload";
  return text.slice(0, 300).replace(/\s+/g, " ").trim();
}

/** Whether a message holds the text a source is filtered by, ignoring case. */
export function contains(m: Message, needle: string): boolean {
  if (!needle) return true;
  const n = needle.toLowerCase();
  return [m.topic, textOf(m.key), readable(m) ?? "", ...(m.headers ?? []).map((h) => textOf(h.value))].some((s) => s.toLowerCase().includes(n));
}
