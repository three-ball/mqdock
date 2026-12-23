import type { ReactNode } from "react";
import { Icon } from "../icons";

/** The panel beside a table. Escape closes it. */
export function Side({ title, label, wide, onClose, children }: { title: string; label: string; wide?: boolean; onClose: () => void; children: ReactNode }) {
  return (
    <aside className={`mq-panel ${wide ? "mq-panel--wide" : ""}`} aria-label={label} onKeyDown={(e) => e.key === "Escape" && onClose()}>
      <header>
        <h2>{title}</h2>
        <button type="button" className="mq-btn mq-btn--icon" aria-label="Close" title="Close" onClick={onClose}>
          <Icon name="x" />
        </button>
      </header>
      {children}
    </aside>
  );
}
