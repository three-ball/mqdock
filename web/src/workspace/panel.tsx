import { useState, type KeyboardEvent } from "react";
import { Icon, kindName } from "../icons";
import { textOf, type MessageRow } from "./buffer";
import { Json } from "./json";
import { bytes, hex, pretty, shown } from "./payload";
import { clock } from "./sources";
import type { Source } from "./store";

const tabs = ["JSON", "Text", "Hex", "Headers"] as const;
type Tab = (typeof tabs)[number];

const size = (n: number) => (n < 1024 ? `${n} B` : n < 1 << 20 ? `${(n / 1024).toFixed(1)} KB` : `${(n / (1 << 20)).toFixed(1)} MB`);

type Props = { row: MessageRow; source: Source; onClose: () => void; onFollow?: () => void; onCopy?: () => void };

export function MessagePanel({ row, source, onClose, onFollow, onCopy }: Props) {
  const m = row.message;
  const binary = m.value.text === undefined;
  // Decoded by a schema, the JSON tab shows that; Hex and Text keep the bytes as they came.
  const source_json = m.decoded === undefined ? m.value : { text: m.decoded };
  const [chosen, setTab] = useState<Tab | null>(null);
  const tab = chosen ?? (pretty(source_json) !== null ? "JSON" : binary ? "Hex" : "Text");
  const kind = kindName[source.kind];

  const facts: [string, string][] = [
    ["Source", source.connection],
    [source.kind === "redis" ? "Channel" : "Topic", m.topic],
    ...(source.kind === "kafka"
      ? ([
          ["Partition", String(m.partition ?? 0)],
          ["Offset", (m.offset ?? 0).toLocaleString("en-US")],
          ["Key", m.key ? textOf(m.key) || "Binary" : "None"],
        ] as [string, string][])
      : source.kind === "redis"
        ? []
        : ([
          ["QoS", String(m.qos ?? 0)],
          ["Retained", m.retained ? "Yes" : "No"],
        ] as [string, string][])),
    ["Received", clock(row.at)],
    ...(m.broker_time ? ([["Broker time", clock(Date.parse(m.broker_time))]] as [string, string][]) : []),
    ["Size", size(row.size)],
    ...(m.decoded_as ? ([["Decoded as", m.decoded_as]] as [string, string][]) : []),
  ];

  const headers = [
    ...(m.content_type ? [{ name: "content-type", value: { text: m.content_type } }] : []),
    ...(m.correlation_data ? [{ name: "correlation-data", value: m.correlation_data }] : []),
    ...(m.headers ?? []),
  ];

  const body = () => {
    if (tab === "Headers") return headers.length ? headers.map((h) => `${h.name}: ${h.value.text ?? `${h.value.base64} (base64)`}`).join("\n") : "No headers";
    if (tab === "Hex") return hex(m.value);
    if (tab === "Text") return binary ? new TextDecoder().decode(bytes(m.value).subarray(0, shown)) : m.value.text!.slice(0, shown);
    const json = pretty(source_json)?.slice(0, shown);
    return json === undefined ? "Not valid JSON" : <Json text={json} />;
  };

  const arrows = (e: KeyboardEvent) => {
    const step = e.key === "ArrowRight" ? 1 : e.key === "ArrowLeft" ? -1 : 0;
    if (!step) return;
    const next = tabs[(tabs.indexOf(tab) + step + tabs.length) % tabs.length];
    setTab(next);
    (e.currentTarget.querySelector(`[data-tab="${next}"]`) as HTMLElement).focus();
  };

  return (
    <aside className="mq-panel" aria-label="Message">
      <header>
        <h2>{kind} message</h2>
        <button type="button" className="mq-btn mq-btn--icon" aria-label="Close" title="Close" onClick={onClose}>
          <Icon name="x" />
        </button>
      </header>
      <dl>
        {facts.map(([name, value]) => (
          <div key={name}>
            <dt>{name}</dt>
            <dd>{value}</dd>
          </div>
        ))}
      </dl>
      {row.truncated ? (
        <p className="hint">This message is too large to keep whole. Only its first part is here.</p>
      ) : (
        row.size > shown && <p className="hint">Showing the first 64 KB of {size(row.size)}.</p>
      )}
      {m.decode_error && (
        <p className="er" role="alert">
          Not decoded: {m.decode_error}
        </p>
      )}
      <div role="tablist" aria-label="Payload format" onKeyDown={arrows}>
        {tabs.map((t) => (
          <button type="button" role="tab" key={t} data-tab={t} aria-selected={t === tab} tabIndex={t === tab ? 0 : -1} onClick={() => setTab(t)}>
            {t}
          </button>
        ))}
      </div>
      <pre role="tabpanel" tabIndex={0}>
        {body()}
      </pre>
      <div className="mq-actions">
        {onFollow && (
          <button type="button" className="mq-btn mq-btn--primary" onClick={onFollow}>
            Follow this key
          </button>
        )}
        {onCopy && (
          <button type="button" className="mq-btn" onClick={onCopy} disabled={row.truncated} title={row.truncated ? "Only part of this message is here" : undefined}>
            Publish a copy
          </button>
        )}
      </div>
    </aside>
  );
}
