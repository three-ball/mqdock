import { useMutation, useQuery } from "@tanstack/react-query";
import { useEffect, useRef, type FormEvent } from "react";
import { api } from "../api";
import { Icon } from "../icons";
import { check, toHeaders, type Connection, type Header } from "./publishing";
import { setDraft, type Draft } from "./store";

export function PublishPanel({ draft, onClose }: { draft: Draft; onClose: () => void }) {
  const connections = useQuery({
    queryKey: ["connections"],
    queryFn: async () => (await api<{ connections: Connection[] }>("GET", "/api/connections")).connections,
  });
  const c = connections.data?.find((x) => x.name === draft.connection) ?? connections.data?.[0];
  const adding = useRef(false); // the next header row to appear takes the focus

  const send = useMutation({
    mutationFn: async () => {
      const kafka = c!.kind === "kafka";
      const mqtt = c!.kind === "mqtt";
      await api("POST", `/api/connections/${encodeURIComponent(c!.name)}/publish`, {
        topic: draft.topic,
        ...(draft.base64 !== undefined ? { value_base64: draft.base64 } : { value: draft.body }),
        headers: c!.kind === "redis" || c!.mqtt_version === "3.1.1" ? undefined : toHeaders(draft.headers),
        key: kafka && draft.key ? draft.key : undefined,
        partition: kafka && draft.partition !== "" ? Number(draft.partition) : undefined,
        qos: mqtt ? draft.qos : undefined,
        retain: mqtt ? draft.retain : undefined,
      });
      return `Published to ${draft.topic}`;
    },
  });
  const { reset } = send;
  // The answer of the last publish says nothing about what is typed now.
  useEffect(reset, [draft, reset]);

  const state = c && check(c, draft.topic);
  const submit = (e: FormEvent) => {
    e.preventDefault();
    if (state?.ok && !send.isPending) send.mutate();
  };
  const setHeader = (i: number, change: Partial<Header>) => setDraft({ headers: draft.headers.map((h, j) => (j === i ? { ...h, ...change } : h)) });

  return (
    <aside className="mq-panel mq-panel--wide pub" aria-label="Publish">
      <header>
        <h2>Publish</h2>
        <button type="button" className="mq-btn mq-btn--icon" aria-label="Close" title="Close" onClick={onClose}>
          <Icon name="x" />
        </button>
      </header>
      {!c ? (
        <p className={connections.isError ? "er" : "hint"}>
          {connections.isError ? connections.error.message : connections.isPending ? "Loading connections" : "There is no connection to publish to."}
        </p>
      ) : (
        <form onSubmit={submit}>
          <div className="pub-body">
            <label className="mq-field">
              Connection
              <select className="mq-input" value={c.name} onChange={(e) => setDraft({ connection: e.target.value })}>
                {connections.data!.map((x) => (
                  <option key={x.name}>{x.name}</option>
                ))}
              </select>
            </label>
            <div className="mq-field">
              <label htmlFor="ptopic">Topic</label>
              <input
                id="ptopic"
                className={`mq-input ${!state!.ok && draft.topic ? "bad" : ""}`}
                aria-describedby="pstate"
                spellCheck={false}
                autoFocus
                value={draft.topic}
                onChange={(e) => setDraft({ topic: e.target.value })}
              />
              <small id="pstate" className={state!.ok ? "oktx" : draft.topic ? "er" : "hint"} role="status">
                {state!.text}
              </small>
            </div>
            {c.kind === "redis" ? null : (
            <div className="two">
              {c.kind === "kafka" ? (
                <>
                  <label className="mq-field">
                    Message key
                    <input className="mq-input" placeholder="Optional" spellCheck={false} value={draft.key} onChange={(e) => setDraft({ key: e.target.value })} />
                  </label>
                  <label className="mq-field">
                    Partition
                    <input className="mq-input" type="number" min="0" placeholder="Automatic" value={draft.partition} onChange={(e) => setDraft({ partition: e.target.value })} />
                  </label>
                </>
              ) : (
                <>
                  <label className="mq-field">
                    QoS
                    <select className="mq-input" value={draft.qos} onChange={(e) => setDraft({ qos: Number(e.target.value) })}>
                      <option>0</option>
                      <option>1</option>
                      <option>2</option>
                    </select>
                  </label>
                  <div className="mq-field">
                    Retain
                    <label className="box">
                      <input type="checkbox" checked={draft.retain} onChange={(e) => setDraft({ retain: e.target.checked })} />
                      Keep on the broker
                    </label>
                  </div>
                </>
              )}
            </div>
            )}
            {c.kind === "redis" ? (
              <p className="hint">Redis channels take a payload only.</p>
            ) : c.mqtt_version === "3.1.1" ? (
              <p className="hint">MQTT 3.1.1 has no headers.</p>
            ) : (
              <fieldset>
                <legend>Headers</legend>
                {draft.headers.map((h, i) => (
                  <div className="kv" key={i}>
                    <input
                      className="mq-input mono"
                      placeholder="key"
                      aria-label={`Header ${i + 1} key`}
                      spellCheck={false}
                      ref={(el) => {
                        if (el && adding.current && i === draft.headers.length - 1) {
                          adding.current = false;
                          el.focus();
                        }
                      }}
                      value={h.key}
                      onChange={(e) => setHeader(i, { key: e.target.value })}
                    />
                    <input className="mq-input mono" placeholder="value" aria-label={`Header ${i + 1} value`} spellCheck={false} value={h.value} onChange={(e) => setHeader(i, { value: e.target.value })} />
                    <button
                      type="button"
                      className="mq-btn mq-btn--icon"
                      aria-label={`Remove header ${i + 1}`}
                      title="Remove header"
                      onClick={() => setDraft({ headers: draft.headers.filter((_, j) => j !== i) })}
                    >
                      <Icon name="x" />
                    </button>
                  </div>
                ))}
                <button
                  type="button"
                  className="mq-btn add"
                  onClick={() => {
                    adding.current = true;
                    setDraft({ headers: [...draft.headers, { key: "", value: "" }] });
                  }}
                >
                  <Icon name="ad" />
                  Add header
                </button>
              </fieldset>
            )}
            {draft.base64 !== undefined ? (
              <div className="mq-field">
                Payload
                <span className="hint">A binary payload, sent as it was received.</span>
                <button type="button" className="mq-btn" onClick={() => setDraft({ base64: undefined })}>
                  Write text instead
                </button>
              </div>
            ) : (
              <label className="mq-field grow">
                Payload
                <textarea className="mq-input mono" spellCheck={false} value={draft.body} onChange={(e) => setDraft({ body: e.target.value })} />
              </label>
            )}
          </div>
          <footer>
            {(send.isError || send.isSuccess) && (
              <p className={send.isError ? "er" : "oktx"} role={send.isError ? "alert" : "status"}>
                {send.isError ? send.error.message : send.data}
              </p>
            )}
            <button className="mq-btn mq-btn--primary" disabled={!state!.ok || send.isPending}>
              {send.isPending ? "Publishing" : "Publish message"}
            </button>
          </footer>
        </form>
      )}
    </aside>
  );
}
