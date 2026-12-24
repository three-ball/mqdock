import { useLayoutEffect, useRef, useState } from "react";
import { Glyph } from "../icons";
import type { MessageRow } from "../workspace/buffer";
import { Lanes } from "../workspace/lanes";
import type { Kind } from "./conninput";
import { hops, path, type FlowStep, type RunStep } from "./runview";

/** The topics and keys of a flow with their brokers, left to right, and how far the message of one run got. */
export function FlowDiagram({ steps, run, kinds }: { steps: FlowStep[]; run?: RunStep[]; kinds: Record<string, Kind> }) {
  const box = useRef<HTMLDivElement>(null);
  const [width, setWidth] = useState(0);
  useLayoutEffect(() => {
    const watch = new ResizeObserver(([e]) => setWidth(e.contentRect.width));
    watch.observe(box.current!);
    return () => watch.disconnect();
  }, []);
  const columns = path(steps);
  const share = `((100% - 32px) / ${columns.length || 1})`;
  const xs = columns.map((_, i) => 16 + i * ((width - 32) / columns.length) + 12);
  return (
    <div className="mq-flow" ref={box}>
      {width > 0 && columns.length > 0 && (
        <Lanes
          xs={xs}
          links={columns.slice(1).map((_, a) => ({ a, count: 3 }))}
          paused={false}
          hops={hops(columns, run).map((h) => ({ column: h.column, row: { seq: h.at, at: h.at } as MessageRow }))}
        />
      )}
      {columns.map(({ conn, topic, ids }, i) => {
        const here = steps.filter((s) => ids.includes(s.id));
        const failed = run?.some((s) => ids.includes(s.id) && s.status === "failed");
        const left = `calc(16px + ${i} * ${share} + 12px)`;
        return (
          <div key={ids[0]}>
            <div className={`mq-node ${failed ? "down" : ""}`} style={{ left }} data-n={i}>
              {kinds[conn] && <Glyph kind={kinds[conn]} />}
            </div>
            <section className="mq-source" style={{ left, width: `calc(${share} - 16px)` }} aria-label={`${conn} ${topic}`} data-n={i}>
              <b title={conn}>{conn}</b>
              <span>{failed ? <span className="er">Failed here</span> : here.some((s) => s.kind === "publish") ? "Published here" : "Expected here"}</span>
              <time className="no" title={topic}>
                {topic}
              </time>
            </section>
          </div>
        );
      })}
    </div>
  );
}
