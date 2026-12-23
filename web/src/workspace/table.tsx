import { useVirtualizer } from "@tanstack/react-virtual";
import { useLayoutEffect, useRef, useState } from "react";
import { Icon } from "../icons";
import { preview, textOf, type Row } from "./buffer";
import { clock } from "./sources";
import type { Source } from "./store";

const rowHeight = 33; // --row-h

/** All messages on one time line. Only the rows on screen are in the page. */
export function Messages({ rows, sources, dropped }: { rows: Row[]; sources: Source[]; dropped: number }) {
  const box = useRef<HTMLDivElement>(null);
  const atEnd = useRef(true);
  const [seen, setSeen] = useState<number | null>(null); // the newest row when the person scrolled up
  const virtual = useVirtualizer({ count: rows.length, getScrollElement: () => box.current, estimateSize: () => rowHeight, overscan: 15 });
  const newest = rows.reduce((max, r) => Math.max(max, r.seq), 0);
  const unseen = seen === null ? 0 : rows.filter((r) => r.kind === "message" && r.seq > seen).length;

  // Stay at the newest message unless the person scrolled away to read.
  useLayoutEffect(() => {
    if (atEnd.current && box.current) box.current.scrollTop = box.current.scrollHeight;
  }, [newest, rows.length]);

  const toEnd = () => {
    atEnd.current = true;
    setSeen(null);
    box.current!.scrollTop = box.current!.scrollHeight;
  };
  const scrolled = () => {
    const el = box.current!;
    const end = el.scrollHeight - el.scrollTop - el.clientHeight < rowHeight;
    if (end !== atEnd.current) {
      atEnd.current = end;
      setSeen(end ? null : newest);
    }
  };

  const items = virtual.getVirtualItems();
  const columns = sources.length + 1;
  const wide = sources.length < 4;
  const space = (height: number) =>
    height > 0 && (
      <tr aria-hidden="true">
        <td colSpan={columns} style={{ height, padding: 0, border: 0 }} />
      </tr>
    );

  return (
    <>
      {dropped > 0 && <p className="dropped">Dropped {dropped.toLocaleString("en-US")} older messages. Each source keeps the latest 5,000.</p>}
      <div className="scroll" ref={box} onScroll={scrolled} tabIndex={0}>
        <table className="mq-messages" aria-rowcount={rows.length}>
          <caption>Messages from all sources, by time received</caption>
          <colgroup>
            <col style={{ width: 112 }} />
            {sources.map((s) => (
              <col key={s.id} />
            ))}
          </colgroup>
          <tbody>
            {space(items[0]?.start ?? 0)}
            {items.map((item) => {
              const row = rows[item.index];
              if (row.kind === "note")
                return (
                  <tr key={row.seq} className={`note ${row.bad ? "" : "q"}`}>
                    <td colSpan={columns}>
                      {clock(row.at)} {row.text}
                    </td>
                  </tr>
                );
              const m = row.message;
              const name = m.key ? textOf(m.key) || "Binary key" : m.topic;
              return (
                <tr key={row.seq}>
                  <td>{clock(row.at)}</td>
                  {sources.map((s) =>
                    s.id === row.source ? (
                      <td key={s.id}>
                        <div className="mq-cell">
                          <b title={name}>{name}</b>
                          <span title={wide ? undefined : preview(m)}>{wide && preview(m)}</span>
                        </div>
                      </td>
                    ) : (
                      <td key={s.id} />
                    ),
                  )}
                </tr>
              );
            })}
            {space(virtual.getTotalSize() - (items.at(-1)?.end ?? 0))}
          </tbody>
        </table>
      </div>
      {unseen > 0 && (
        <button type="button" className="mq-btn mq-more" onClick={toEnd}>
          <Icon name="dn" />
          {unseen.toLocaleString("en-US")} new {unseen === 1 ? "message" : "messages"}
        </button>
      )}
    </>
  );
}
