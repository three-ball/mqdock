import { useMutation, useQuery } from "@tanstack/react-query";
import { useState, type FormEvent } from "react";
import { api } from "../api";
import { Icon } from "../icons";
import { ReadKey } from "./readkey";
import { addSource, replaceSource, type Source, type SourceSpec, type Start } from "./store";

type Connection = { name: string; kind: "mqtt" | "kafka" | "redis"; mode: string };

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
  const add = useMutation({ mutationFn: (spec: SourceSpec) => (source ? replaceSource(source, spec) : addSource(spec)), onSuccess: onClose });
  const connection = connections.data?.find((c) => c.name === chosen) ?? connections.data?.[0];

  const submit = (e: FormEvent<HTMLFormElement>) => {
    e.preventDefault();
    if (!connection) return;
    const data = new FormData(e.currentTarget);
    const kafka = connection.kind === "kafka";
    add.mutate({
      connection: connection.name,
      kind: connection.kind,
      mode: connection.mode,
      topic: String(data.get("topic")).trim(),
      filter: String(data.get("filter")),
      from: kafka ? from : undefined,
      offset: kafka && from === "offset" ? Number(data.get("offset")) : undefined,
      time: kafka && from === "time" ? new Date(String(data.get("time"))).toISOString() : undefined,
    });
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
                Only show messages containing
                <input className="mq-input" name="filter" defaultValue={source?.filter} placeholder="Optional" spellCheck={false} />
              </label>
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
