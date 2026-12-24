import { memo } from "react";
import { highlight } from "./highlight";

// shortcut: a longer text stays plain, or tens of thousands of spans would slow the page.
const limit = 100_000;

/** Formatted JSON in the theme's colours, for the inside of a <pre>. */
export const Json = memo(({ text }: { text: string }) =>
  text.length > limit
    ? text
    : highlight(text).map((p, i) =>
        p.kind ? (
          <span key={i} className={`json-${p.kind}`}>
            {p.text}
          </span>
        ) : (
          p.text
        ),
      ),
);
