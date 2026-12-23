import { useEffect, useState } from "react";
import { Glyph, Icon } from "../icons";
import { removeSource, setFilter, type Source } from "./store";

export const clock = (at: number) => {
  const d = new Date(at);
  return `${d.toLocaleTimeString("en-GB")}.${String(d.getMilliseconds()).padStart(3, "0")}`;
};

/** The heads of the table's columns, one per source, over the brokers they come from. */
export function Sources({ sources, paused }: { sources: Source[]; paused: boolean }) {
  // The rate falls when nothing arrives, so it needs a clock of its own.
  const [now, setNow] = useState(Date.now());
  useEffect(() => {
    const t = setInterval(() => setNow(Date.now()), 1000);
    return () => clearInterval(t);
  }, []);
  const [filtering, setFiltering] = useState<number | null>(null);
  const tight = sources.length > 3;
  const column = `((100% - 112px) / ${sources.length})`;

  return (
    <div className={`mq-flow ${paused ? "paused" : ""}`}>
      {sources.map((s, i) => {
        const down = s.status !== "ready";
        const rate = Math.round(s.recent.filter((t) => t > now - 5000).length / 5);
        const left = `calc(112px + ${i} * ${column} + 12px)`;
        const name = s.kind === "mqtt" ? "MQTT" : "Kafka";
        const problem = s.status === "closed" ? "Stopped" : "Disconnected, retrying";
        return (
          <div key={s.id}>
            <div className={`mq-node ${down ? "down" : ""}`} style={{ left }}>
              <Glyph kind={s.kind} />
            </div>
            <section className={`mq-source ${tight ? "tight" : ""}`} style={{ left, width: `calc(${column} - 16px)` }} aria-label={`${name} ${s.topic}`}>
              <b title={`${name} ${s.topic}`}>
                <i>{name}</i> {s.topic}
              </b>
              <span title={s.error}>
                {down ? <span className="er">{problem}</span> : `${tight ? "" : `${s.connection}, ${s.mode}, `}${rate} msg/s`}
              </span>
              {filtering === s.id ? (
                <input
                  aria-label={`Only show messages of ${s.topic} containing`}
                  placeholder="Only containing"
                  autoFocus
                  value={s.filter}
                  onChange={(e) => setFilter(s, e.target.value)}
                  onBlur={() => setFiltering(null)}
                  onKeyDown={(e) => (e.key === "Enter" || e.key === "Escape") && setFiltering(null)}
                />
              ) : (
                <time className="no">{s.filter ? `Filtered by ${s.filter}` : `Listening since ${clock(s.since).slice(0, 8)}`}</time>
              )}
              <div className="tools">
                <button
                  type="button"
                  className="mq-btn mq-btn--icon"
                  aria-label={`Filter ${s.topic}`}
                  title={`Filter ${s.topic}`}
                  style={s.filter ? { color: "var(--accent-text)" } : undefined}
                  // Keeps the focus, or the blur would close the box this click opens.
                  onMouseDown={(e) => e.preventDefault()}
                  onClick={() => setFiltering(filtering === s.id ? null : s.id)}
                >
                  <Icon name="fi" />
                </button>
                <button type="button" className="mq-btn mq-btn--icon" aria-label={`Remove ${s.topic}`} title={`Remove ${s.topic}`} onClick={() => removeSource(s)}>
                  <Icon name="x" />
                </button>
              </div>
            </section>
          </div>
        );
      })}
      <span className="recv" title="The time mqdock received each message, not the broker time">
        Received
      </span>
    </div>
  );
}
