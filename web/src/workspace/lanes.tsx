// The lines between the brokers, and the dot that travels the path of the followed value.
import { useEffect, useLayoutEffect, useRef, useState } from "react";
import type { MessageRow } from "./buffer";
import { duration } from "./follow";

const y0 = 80; // the middle of a broker node
const nodeWidth = 48;

/** A path from a to b that runs beside the straight line; o from -1 to 1 spreads the lanes. */
function lane(a: number, b: number, o: number) {
  const g = b - a;
  const y = y0 + o * 17;
  const Y = y0 + o * 56;
  const turn = Math.min(44, g * 0.3);
  const xa = a + turn - Math.abs(o) * turn * 0.6;
  const xb = b - (xa - a);
  const r = Math.min(9, Math.abs(Y - y) / 2, turn * 0.35);
  const d = Math.sign(Y - y);
  if (r < 1) return `M${a},${y}H${b}`;
  return `M${a},${y}H${xa - r}Q${xa},${y} ${xa},${y + d * r}V${Y - d * r}Q${xa},${Y} ${xa + r},${Y}H${xb - r}Q${xb},${Y} ${xb},${Y - d * r}V${y + d * r}Q${xb},${y} ${xb + r},${y}H${b}`;
}
const offsets = (n: number) => Array.from({ length: n }, (_, i) => (n === 1 ? 0 : (i / (n - 1)) * 2 - 1));

type Props = {
  xs: number[];
  links: { a: number; count: number }[]; // between source a and a+1
  hops: { column: number; row: MessageRow }[];
  paused: boolean;
};

export function Lanes({ xs, links, hops, paused }: Props) {
  const svg = useRef<SVGSVGElement>(null);
  const [labels, setLabels] = useState<{ x: number; y: number; text: string }[]>([]);
  const frozen = useRef(paused);
  frozen.current = paused;

  const segments = hops.slice(1).map((p, i) => {
    const A = hops[i].column;
    const B = p.column;
    const back = B < A;
    const link = links.find((l) => l.a === Math.min(A, B) && Math.abs(A - B) === 1);
    const u = link ? offsets(link.count)[Math.round((link.count - 1) * 0.25)] : -1;
    return { back, d: back ? lane(xs[B] + nodeWidth, xs[A], u) : lane(xs[A] + nodeWidth, xs[B], u), from: hops[i].row.at, to: p.row.at };
  });
  // The animation starts over only when the path is another one, not on every render.
  const path = hops.map((h) => `${h.row.seq}@${Math.round(xs[h.column])}`).join(" ");

  useLayoutEffect(() => {
    const lines = svg.current!.querySelectorAll<SVGPathElement>(".fc");
    setLabels(
      segments.map((s, i) => {
        const m = lines[i].getPointAtLength(lines[i].getTotalLength() / 2);
        return { x: m.x, y: m.y, text: `+${duration(s.to - s.from)}` };
      }),
    );
  }, [path]);

  useEffect(() => {
    const el = svg.current!;
    const flow = el.parentElement!;
    const lines = el.querySelectorAll<SVGPathElement>(".fc");
    const dots = el.querySelectorAll<SVGCircleElement>(".dot");
    const start = hops[0]?.row.at ?? 0;
    const total = Math.max(1, (hops.at(-1)?.row.at ?? 0) - start);
    const length = Math.max(1600, Math.min(4200, total * 16));
    const ease = (x: number) => (x < 0.5 ? 2 * x * x : 1 - (2 - 2 * x) ** 2 / 2);
    const set = (f: number) => {
      const t = start + f * total;
      let at = 0;
      segments.forEach((s, i) => {
        const line = lines[i];
        const L = line.getTotalLength();
        // Two hops at the same moment still have to arrive.
        const x = t >= s.to ? 1 : Math.max(0, (t - s.from) / (s.to - s.from || 1));
        const l = ease(x) * L;
        const tail = Math.min(l, 70);
        line.style.strokeDasharray = `${tail} ${L * 2}`;
        line.style.strokeDashoffset = String(-(s.back ? L - l : l - tail));
        line.style.opacity = x > 0 && x < 1 ? "1" : "0";
        if (x >= 1) at = i + 1;
        if (x > 0 || i === 0) {
          const p = line.getPointAtLength(s.back ? L - l : l);
          dots.forEach((c) => {
            c.setAttribute("cx", String(p.x));
            c.setAttribute("cy", String(p.y));
          });
        }
      });
      flow.querySelectorAll<HTMLElement>("[data-n]").forEach((n) => n.classList.toggle("hit", hops.slice(0, at + 1).some((h) => h.column === Number(n.dataset.n))));
    };
    const still = matchMedia("(prefers-reduced-motion: reduce)");
    let frame = 0;
    const play = () => {
      cancelAnimationFrame(frame);
      if (still.matches || !segments.length) return set(1);
      let elapsed = 0;
      let before = performance.now();
      const run = (now: number) => {
        if (!frozen.current) elapsed = (elapsed + now - before) % (length + 1800);
        before = now;
        set(Math.min(1, elapsed / length));
        frame = requestAnimationFrame(run);
      };
      frame = requestAnimationFrame(run);
    };
    still.addEventListener("change", play);
    play();
    return () => {
      cancelAnimationFrame(frame);
      still.removeEventListener("change", play);
      flow.querySelectorAll("[data-n]").forEach((n) => n.classList.remove("hit"));
    };
  }, [path]);

  return (
    <>
      <svg className="w" aria-hidden="true" ref={svg}>
        {links.flatMap(({ a, count }) =>
          offsets(count).map((u, i) => {
            const d = lane(xs[a] + nodeWidth, xs[a + 1], u);
            const style = { "--d": `${(3 + ((i * 0.618) % 1) * 1.8).toFixed(2)}s`, "--l": `-${((i * 1.37) % 4.8).toFixed(2)}s` } as React.CSSProperties;
            return (
              <g key={`${a}:${i}`}>
                <path d={d} fill="none" stroke="color-mix(in srgb,var(--text) 22%,var(--surface))" />
                <path className="amb" pathLength={100} d={d} fill="none" stroke="var(--text)" strokeWidth={1.4} strokeLinecap="round" opacity={0.5} style={style} />
              </g>
            );
          }),
        )}
        {segments.map((s, i) => (
          <g key={i}>
            <path d={s.d} fill="none" stroke="var(--accent)" strokeWidth={1.5} opacity={0.5} />
            <path className="fc" d={s.d} fill="none" stroke="var(--accent)" strokeWidth={2.5} strokeLinecap="round" />
          </g>
        ))}
        {segments.length > 0 && (
          <>
            <circle className="dot" r={9} fill="var(--accent)" opacity={0.18} />
            <circle className="dot" r={3.5} fill="var(--accent)" />
          </>
        )}
      </svg>
      {labels.map((l, i) => (
        <span key={i} className="mq-hop" style={{ left: l.x, top: l.y }}>
          {l.text}
        </span>
      ))}
    </>
  );
}
