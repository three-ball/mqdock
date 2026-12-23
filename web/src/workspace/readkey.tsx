import { useMutation } from "@tanstack/react-query";
import type { FormEvent } from "react";
import { api } from "../api";

type Bytes = { text?: string; base64?: string };
type Key = { exists: boolean; type?: string; ttl_ms?: number; value?: Bytes; fields?: { name: string; value: Bytes }[]; truncated?: boolean };

const text = (b: Bytes) => b.text ?? (b.base64 ? `${b.base64} (base64)` : "");

/** What a Redis key holds now. Nothing is watched and nothing is written. */
export function ReadKey({ connection }: { connection: string }) {
  const read = useMutation({
    mutationFn: (key: string) => api<Key>("GET", `/api/connections/${encodeURIComponent(connection)}/key?key=${encodeURIComponent(key)}`),
  });
  const submit = (e: FormEvent<HTMLFormElement>) => {
    e.preventDefault();
    read.mutate(String(new FormData(e.currentTarget).get("key")));
  };
  const k = read.data;
  return (
    <form className="mq-form" onSubmit={submit}>
      <label>
        Key
        <input className="mq-input" name="key" required spellCheck={false} placeholder="device:aa:bb:last_seen" />
      </label>
      <div className="mq-actions" style={{ margin: 0 }}>
        <button className="mq-btn mq-btn--primary" disabled={read.isPending}>
          Read key
        </button>
      </div>
      {read.isError && (
        <p className="er" role="alert">
          {read.error.message}
        </p>
      )}
      {k && !k.exists && (
        <p className="hint" role="status">
          This key does not exist.
        </p>
      )}
      {k?.exists && (
        <>
          <dl>
            <div>
              <dt>Type</dt>
              <dd>{k.type}</dd>
            </div>
            <div>
              <dt>TTL</dt>
              <dd>{k.ttl_ms ? `${Math.ceil(k.ttl_ms / 1000)} s` : "Does not expire"}</dd>
            </div>
          </dl>
          {k.value && <pre>{text(k.value)}</pre>}
          {k.fields && <pre>{k.fields.map((f) => `${f.name}: ${text(f.value)}`).join("\n")}</pre>}
          {k.type !== "string" && k.type !== "hash" && <p className="hint">Only strings and hashes are shown.</p>}
          {k.truncated && <p className="hint">Too large: only the beginning is shown.</p>}
        </>
      )}
    </form>
  );
}
