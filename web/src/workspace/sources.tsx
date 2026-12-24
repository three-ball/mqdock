import { useEffect, useLayoutEffect, useRef, useState, type DragEvent } from "react";
import { Glyph, Icon, kindName } from "../icons";
import { contains, type MessageRow, type Row } from "./buffer";
import { isMessage, laneCount, linked } from "./follow";
import { Lanes } from "./lanes";
import { copyText } from "../copy";
import { moveSource, removeSource, setFilter, type Source } from "./store";

export const clock = (at: number) => {
  const d = new Date(at);
  return `${d.toLocaleTimeString("en-GB")}.${String(d.getMilliseconds()).padStart(3, "0")}`;
};

const dragType = "application/x-mqdock-source";

/** The heads of the table's columns, one per source, over the brokers they come from. */
type Props = { sources: Source[]; rows: Row[]; hops: MessageRow[]; follow: string; paused: boolean; onEdit: (s: Source) => void };

export function Sources({ sources, rows, hops, follow, paused, onEdit }: Props) {
  const box = useRef<HTMLDivElement>(null);
  const [width, setWidth] = useState(0);
  useLayoutEffect(() => {
    const watch = new ResizeObserver(([e]) => setWidth(e.contentRect.width));
    watch.observe(box.current!);
    return () => watch.disconnect();
  }, []);
  // The rate falls when nothing arrives, so it needs a clock of its own.
  const [now, setNow] = useState(Date.now());
  useEffect(() => {
    const t = setInterval(() => setNow(Date.now()), 1000);
    return () => clearInterval(t);
  }, []);
  const [filtering, setFiltering] = useState<number | null>(null);
  const [copied, setCopied] = useState<{ id: number; ok: boolean } | null>(null);
  useEffect(() => {
    const t = setTimeout(() => setCopied(null), 1500);
    return () => clearTimeout(t);
  }, [copied]);
  const tight = sources.length > 3;
  const column = `((100% - 112px) / ${sources.length})`;
  const rates = sources.map((s) => Math.round(s.recent.filter((t) => t > now - 5000).length / 5));
  const xs = sources.map((_, i) => 112 + i * ((width - 112) / sources.length) + 12);
  const links = linked(rows, sources).flatMap((shared, a) => {
    const pair = [sources[a], sources[a + 1]];
    if (pair.some((s) => s.status !== "ready")) return [];
    const crowd = follow !== "" && rows.some((r) => isMessage(r) && pair.some((s) => s.id === r.source) && !contains(r.message, follow));
    const count = laneCount(shared, crowd, rates[a], rates[a + 1]);
    return count ? [{ a, count }] : [];
  });

  return (
    <div className={`mq-flow ${paused ? "paused" : ""}`} ref={box}>
      {width > 0 && <Lanes xs={xs} links={links} paused={paused} hops={hops.map((row) => ({ row, column: sources.findIndex((s) => s.id === row.source) }))} />}
      {sources.map((s, i) => {
        const down = s.status !== "ready";
        const rate = rates[i];
        const hop = hops.find((h) => h.source === s.id);
        const left = `calc(112px + ${i} * ${column} + 12px)`;
        const name = kindName[s.kind];
        const problem = s.status === "closed" ? "Stopped" : "Disconnected, retrying";
        // Dropping one column's broker or heading on another puts it at that place.
        const target = {
          onDragOver: (e: DragEvent) => e.dataTransfer.types.includes(dragType) && e.preventDefault(),
          onDrop: (e: DragEvent) => {
            e.preventDefault();
            moveSource(Number(e.dataTransfer.getData(dragType)), i);
          },
        };
        const drag = { draggable: true, onDragStart: (e: DragEvent) => e.dataTransfer.setData(dragType, String(s.id)) };
        return (
          <div key={s.id}>
            <button type="button" className={`mq-node ${down ? "down" : ""}`} style={{ left }} data-n={i} aria-label={`Edit ${name} ${s.topic}`} title="Click to edit. Drag, or press left and right, to move." onClick={() => onEdit(s)} {...drag} {...target}
              onKeyDown={(e) => {
                const step = e.key === "ArrowLeft" ? -1 : e.key === "ArrowRight" ? 1 : 0;
                if (!step) return;
                e.preventDefault();
                const node = e.currentTarget;
                moveSource(s.id, i + step);
                requestAnimationFrame(() => node.focus()); // moving the element can drop the focus
              }}>
              <Glyph kind={s.kind} />
            </button>
            <section className={`mq-source ${tight ? "tight" : ""}`} style={{ left, width: `calc(${column} - 16px)` }} aria-label={`${name} ${s.topic}`} data-n={i} {...target}>
              <b title={`${name} ${s.topic}`} {...drag}>
                <i>{name}</i>{" "}
                <button type="button" className="copy" aria-label={`Copy ${s.topic}`} title={`Copy ${s.topic}`} onClick={() => copyText(s.topic).then((ok) => setCopied({ id: s.id, ok }))}>
                  {s.topic}
                </button>
              </b>
              <span title={s.error}>
                {copied?.id === s.id ? (
                  <output>{copied.ok ? "Topic copied" : "Could not copy"}</output>
                ) : down ? <span className="er">{problem}</span> : `${tight ? "" : `${s.connection}, ${s.mode}, `}${rate} msg/s`}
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
              ) : hop ? (
                <time>{clock(hop.at)}</time>
              ) : (
                <time className="no">{s.filter ? `Filtered by ${s.filter}` : follow ? "Not seen here" : `Listening since ${clock(s.since).slice(0, 8)}`}</time>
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
