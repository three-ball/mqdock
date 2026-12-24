import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useState, type FormEvent } from "react";
import { api } from "../api";
import { Icon } from "../icons";
import { useMe } from "../session";
import { ReadKey } from "./readkey";
import { addSource, replaceSource, type Source, type SourceSpec, type Start } from "./store";

type Connection = { name: string; kind: "mqtt" | "kafka" | "redis"; mode: string };
type Saved = { id: number; connection: string; topic: string; from?: Start; filter?: string };

// A datetime-local input takes the time of this machine, without a zone.
const local = (iso: string) => new Date(Date.parse(iso) - new Date(iso).getTimezoneOffset() * 60_000).toISOString().slice(0, 19);

/** With a source, changes it; without one, adds one. */
export function AddSource({ source, onClose }: { source?: Source; onClose: () => void }) {
  const connections = useQuery({
    queryKey: ["connections"],
    queryFn: async () => (await api<{ connections: Connection[] }>("GET", "/api/connections")).connections,
  });
  const [chosen, setChosen] = useState(source?.connection ?? "");
  const [from, setFrom] = useState<Start>(source?.from ?? "latest");
  const [keys, setKeys] = useState(false); // Redis: read a key in place of watching a channel
  const me = useMe();
  const editor = me.data?.role === "editor" || me.data?.role === "admin";
  const queryClient = useQueryClient();
  const saved = useQuery({ queryKey: ["sources"], queryFn: async () => (await api<{ sources: Saved[] }>("GET", "/api/sources")).sources });
  const reload = () => queryClient.invalidateQueries({ queryKey: ["sources"] });
  const forget = useMutation({ mutationFn: (id: number) => api("DELETE", `/api/sources/${id}`), onSettled: reload });
  const add = useMutation({
    mutationFn: async ({ spec, keep }: { spec: SourceSpec; keep?: boolean }) => {
      await (source ? replaceSource(source, spec) : addSource(spec));
      if (!keep) return;
      const { connection, topic, filter } = spec;
      // An offset or a time is for this once; only latest and earliest mean the same later.
      const from = spec.from === "latest" || spec.from === "earliest" ? spec.from : undefined;
      await api("POST", "/api/sources", { connection, topic, filter, from });
      await reload();
    },
    onSuccess: onClose,
  });
  const quickAdd = (s: Saved) => {
    const c = connections.data?.find((c) => c.name === s.connection);
    if (!c) return;
    const from = c.kind === "kafka" ? (s.from ?? "latest") : undefined;
    add.mutate({ spec: { connection: c.name, kind: c.kind, mode: c.mode, topic: s.topic, from, filter: s.filter ?? "" } });
  };
  const connection = connections.data?.find((c) => c.name === chosen) ?? connections.data?.[0];

  const submit = (e: FormEvent<HTMLFormElement>) => {
    e.preventDefault();
    if (!connection) return;
    const data = new FormData(e.currentTarget);
    const kafka = connection.kind === "kafka";
    const spec: SourceSpec = {
      connection: connection.name,
      kind: connection.kind,
      mode: connection.mode,
      topic: String(data.get("topic")).trim(),
      filter: String(data.get("filter")),
      from: kafka ? from : undefined,
      offset: kafka && from === "offset" ? Number(data.get("offset")) : undefined,
      time: kafka && from === "time" ? new Date(String(data.get("time"))).toISOString() : undefined,
    };
    add.mutate({ spec, keep: data.get("keep") === "on" });
  };

  return (
    <aside className="mq-panel" aria-label={source ? "Edit source" : "Add source"} onKeyDown={(e) => e.key === "Escape" && onClose()}>
      <header>
        <h2>{source ? "Edit source" : "Add source"}</h2>
        <button type="button" className="mq-btn mq-btn--icon" aria-label="Close" title="Close" onClick={onClose}>
          <Icon name="x" />
        </button>
      </header>
      {connections.isError && (
        <p className="er" role="alert">
          {connections.error.message}
        </p>
      )}
      {connections.data?.length === 0 && <p className="hint">There is no connection you can read. An admin adds them in connections.yaml.</p>}
      {!source && !!saved.data?.length && (
        <section className="mq-saved" aria-label="Saved sources">
          <h3>Saved</h3>
          <ul>
            {saved.data.map((s) => (
              <li key={s.id}>
                <button type="button" className="pick" disabled={add.isPending} title={`Add ${s.topic}`} onClick={() => quickAdd(s)}>
                  <b>{s.topic}</b>
                  <small>
                    {s.connection}
                    {s.filter ? `, containing ${s.filter}` : ""}
                  </small>
                </button>
                {editor && (
                  <button type="button" className="mq-btn mq-btn--icon" aria-label={`Delete saved ${s.topic}`} title="Delete from saved" onClick={() => forget.mutate(s.id)}>
                    <Icon name="x" />
                  </button>
                )}
              </li>
            ))}
          </ul>
        </section>
      )}
      {forget.isError && (
        <p className="er" role="alert">
          {forget.error.message}
        </p>
      )}
      {connection && (
        <form className="mq-form" onSubmit={submit}>
          <label>
            Connection
            <select className="mq-input" value={connection.name} onChange={(e) => setChosen(e.target.value)} autoFocus>
              {connections.data!.map((c) => (
                <option key={c.name}>{c.name}</option>
              ))}
            </select>
          </label>
          {connection.kind === "redis" && !source && (
            <div role="tablist" aria-label="Redis source">
              {[false, true].map((k) => (
                <button key={String(k)} type="button" role="tab" aria-selected={keys === k} onClick={() => setKeys(k)}>
                  {k ? "Read a key" : "Channel"}
                </button>
              ))}
            </div>
          )}
          {connection.kind === "redis" && keys ? null : connection.kind === "redis" ? (
            <label>
              Channel or pattern
              <input key="redis" className="mq-input" name="topic" defaultValue={source?.topic} required spellCheck={false} placeholder="device:alerts" />
              <small>A * subscribes to every matching channel</small>
            </label>
          ) : connection.kind === "mqtt" ? (
            <label>
              Topic filter
              <input key="mqtt" className="mq-input" name="topic" defaultValue={source?.topic} required spellCheck={false} placeholder="test/device/+/state" />
              <small>+ matches one level, # matches the rest</small>
            </label>
          ) : (
            <>
              <label>
                Topic
                <input key="kafka" className="mq-input" name="topic" defaultValue={source?.topic} required spellCheck={false} placeholder="device.state" />
              </label>
              <label>
                Start from
                <select className="mq-input" value={from} onChange={(e) => setFrom(e.target.value as Start)}>
                  <option value="latest">Latest</option>
                  <option value="earliest">Earliest</option>
                  <option value="offset">Offset</option>
                  <option value="time">Timestamp</option>
                </select>
              </label>
              {from === "offset" && (
                <label>
                  Offset
                  <input className="mq-input" name="offset" type="number" min="0" step="1" defaultValue={source?.offset} required />
                </label>
              )}
              {from === "time" && (
                <label>
                  Timestamp
                  <input className="mq-input" name="time" type="datetime-local" step="1" defaultValue={source?.time && local(source.time)} required />
                </label>
              )}
              <small className="hint">Reads without a consumer group and never commits offsets.</small>
            </>
          )}
          {!(connection.kind === "redis" && keys) && (
            <>
              <label>
                Only keep messages containing
                <input className="mq-input" name="filter" defaultValue={source?.filter} placeholder="Optional" spellCheck={false} />
                <small>Others are not kept, so they cannot push the matching ones out</small>
              </label>
              {editor && (
                <label className="c">
                  <input type="checkbox" name="keep" />
                  Save for quick add
                </label>
              )}
              {add.isError && (
                <p className="er" role="alert">
                  {add.error.message}
                </p>
              )}
              {source && <small className="hint">Changing what is watched clears the messages of this column.</small>}
              <div className="mq-actions" style={{ margin: 0 }}>
                <button className="mq-btn mq-btn--primary" disabled={add.isPending}>
                  {add.isPending ? "Connecting" : source ? "Save source" : "Add source"}
                </button>
              </div>
            </>
          )}
        </form>
      )}
      {connection?.kind === "redis" && keys && <ReadKey key={connection.name} connection={connection.name} />}
    </aside>
  );
}
