// Splits formatted JSON into the pieces that get a colour. Joined again they are the input.
export type Piece = { text: string; kind?: "key" | "string" | "number" | "literal" | "punct" };

const token = /("(?:\\.|[^"\\])*")(?=(\s*:)?)|(-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?)|(true|false|null)|([{}[\],:])/g;

export function highlight(json: string): Piece[] {
  const pieces: Piece[] = [];
  let at = 0;
  for (const m of json.matchAll(token)) {
    if (m.index > at) pieces.push({ text: json.slice(at, m.index) });
    const [text, string, colon, number, literal] = m;
    pieces.push({ text, kind: string ? (colon !== undefined ? "key" : "string") : number ? "number" : literal ? "literal" : "punct" });
    at = m.index + text.length;
  }
  if (at < json.length) pieces.push({ text: json.slice(at) });
  return pieces;
}
