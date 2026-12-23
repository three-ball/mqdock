// The payload of one message as JSON, text or hex.
import type { Bytes } from "./buffer.ts";

export const shown = 64 * 1024;

export function bytes(b: Bytes): Uint8Array {
  if (b.text !== undefined) return new TextEncoder().encode(b.text);
  return Uint8Array.from(atob(b.base64 ?? ""), (c) => c.charCodeAt(0));
}

export const hex = (b: Bytes) => Array.from(bytes(b).subarray(0, shown), (n) => n.toString(16).padStart(2, "0")).join(" ");

export function pretty(b: Bytes): string | null {
  if (b.text === undefined) return null;
  try {
    return JSON.stringify(JSON.parse(b.text), null, 2);
  } catch {
    return null;
  }
}
