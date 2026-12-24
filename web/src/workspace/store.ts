// The live part of the workspace. It lives outside React, so that watching goes on while
// another screen is open.
import { useSyncExternalStore } from "react";
import { api, ApiError } from "../api";
import { queryClient } from "../session";
import { Buffer, contains, type Message, type MessageRow } from "./buffer";
import type { Header } from "./publishing";

export type Start = "latest" | "earliest" | "offset" | "time";

export type SourceSpec = {
  connection: string;
  kind: "mqtt" | "kafka" | "redis";
  mode: string;
  topic: string;
  from?: Start;
  offset?: number;
  time?: string;
  filter: string;
};

export type Source = SourceSpec & {
  id: number; // of the tail on the server
  status: "ready" | "disconnected" | "closed";
  error?: string;
  since: number;
  recent: number[]; // arrival times of the last seconds, for the rate
};

type State = {
  sources: Source[];
  /** "reconnecting": the browser is trying again. "lost": the server ended the stream. */
  link: "ok" | "reconnecting" | "lost";
  paused: number | null; // the last row shown while paused
  version: number;
  follow: string;
  only: boolean; // hide the rows that do not contain the followed value
  selected: MessageRow | null; // kept here, so it stays readable after the buffer drops it
  draft: Draft;
  flow: string | null; // a flow made from a followed path, for the Flows screen
};

export type Draft = {
  open: boolean;
  connection: string;
  topic: string;
  key: string;
  partition: string;
  qos: number;
  retain: boolean;
  headers: Header[];
  body: string;
  base64?: string; // a binary payload copied from a message
};

const emptyDraft: Draft = { open: false, connection: "", topic: "", key: "", partition: "", qos: 1, retain: false, headers: [], body: "" };
const looking = { follow: "", only: false, selected: null };

export const maxSources = 8;
const rateWindow = 5000;

export const buffer = new Buffer();
let state: State = { sources: [], link: "ok", paused: null, version: 0, ...looking, draft: emptyDraft, flow: null };
let stream: { id: string; events: EventSource } | null = null;
let opening: Promise<string> | null = null;
// Events can arrive before the answer that says which source they belong to.
let early: { tail: number; apply: (s: Source) => void }[] = [];
const removed = new Set<number>();
const listeners = new Set<() => void>();
let timer: ReturnType<typeof setTimeout> | undefined;

function set(change: Partial<State>) {
  state = { ...state, ...change, version: state.version + 1 };
  clearTimeout(timer);
  timer = undefined;
  listeners.forEach((l) => l());
}

// A busy topic must not render the page for every message.
function soon() {
  timer ??= setTimeout(() => set({}), 100);
}

export const useWorkspace = () =>
  useSyncExternalStore(
    (l) => {
      listeners.add(l);
      return () => listeners.delete(l);
    },
    () => state,
  );

function deliver(tail: number, apply: (s: Source) => void) {
  const source = state.sources.find((s) => s.id === tail);
  if (source) apply(source);
  else if (!removed.has(tail) && early.length < 1000) early.push({ tail, apply });
}

function onMessage(e: { tail: number; size: number; truncated?: boolean; message: Message }) {
  deliver(e.tail, (s) => {
    const now = Date.now();
    s.recent.push(now);
    while (s.recent[0] < now - rateWindow) s.recent.shift();
    // Not kept at all, so that a busy topic cannot push the matching messages out.
    if (s.filter && !contains(e.message, s.filter)) return soon();
    buffer.add({ kind: "message", source: s.id, at: Date.parse(e.message.received_at), message: e.message, size: e.size, truncated: !!e.truncated });
    soon();
  });
}

function onState(e: { tail: number; status: string; error?: string; at: string }) {
  deliver(e.tail, (s) => {
    const at = Date.parse(e.at);
    const note = (text: string, bad: boolean) => buffer.add({ kind: "note", source: s.id, at, text, bad });
    const before = s.status;
    if (e.status === "ready") s.status = "ready";
    if (e.status === "disconnected" && before !== "disconnected") {
      s.status = "disconnected";
      s.error = e.error;
      note(`${s.connection} disconnected. Messages sent until it reconnects may be missing here.`, true);
    }
    if (e.status === "reconnected" && before === "disconnected") {
      s.status = "ready";
      s.error = undefined;
      note(`${s.connection} reconnected.`, false);
    }
    if (e.status === "closed" && before !== "closed") {
      s.status = "closed";
      note(`${s.connection} stopped sending ${s.topic}${e.error ? `: ${e.error}` : ""}. Remove the source and add it again.`, true);
    }
    set({ sources: [...state.sources] });
  });
}

// Gives up the stream and tells the server, which frees the source slots at once and not
// after the grace time. keepalive lets the request outlive a page that is going away.
function drop(): Promise<unknown> {
  if (!stream) return Promise.resolve();
  const { id } = stream;
  stream.events.close();
  stream = null;
  // It may be gone already; there is nothing to tell the person either way.
  return fetch(`/api/streams/${id}`, { method: "DELETE", keepalive: true, headers: { "X-MQDOCK-CSRF": "1" } }).catch(() => {});
}

function lost() {
  drop();
  set({ link: "lost" });
  // The stream also ends when the session does: this brings up the sign-in screen then.
  queryClient.invalidateQueries({ queryKey: ["me"] });
}

async function open(): Promise<string> {
  if (stream) return stream.id;
  opening ??= (async () => {
    const { id } = await api<{ id: string }>("POST", "/api/streams");
    const events = new EventSource(`/api/streams/${id}/events`);
    const on = (name: string, handle: (data: never) => void) =>
      events.addEventListener(name, (e) => handle(JSON.parse((e as MessageEvent).data) as never));
    on("message", onMessage);
    on("state", onState);
    on("dropped", (d: { count: number }) => {
      buffer.dropped += d.count;
      soon();
    });
    events.addEventListener("end", lost);
    events.onopen = () => set({ link: "ok" });
    events.onerror = () => (events.readyState === EventSource.CLOSED ? lost() : set({ link: "reconnecting" }));
    stream = { id, events };
    return id;
  })().finally(() => (opening = null));
  return opening;
}

export async function addSource(spec: SourceSpec): Promise<void> {
  const { connection, topic, from, offset, time } = spec;
  let id: string;
  let tail: { id: number };
  try {
    id = await open();
    tail = await api("POST", `/api/streams/${id}/tails`, { connection, topic, from, offset, time });
  } catch (error) {
    // The server forgot the stream, for instance after a restart: start a new one next time.
    if (error instanceof ApiError && error.status === 404 && /stream/i.test(error.message)) lost();
    if (error instanceof ApiError && error.status === 401) queryClient.invalidateQueries({ queryKey: ["me"] });
    throw error;
  }
  const source: Source = { ...spec, id: tail.id, status: "ready", since: Date.now(), recent: [] };
  set({ sources: [...state.sources, source] });
  const mine = early.filter((e) => e.tail === source.id);
  early = early.filter((e) => e.tail !== source.id);
  mine.forEach((e) => e.apply(source));
}

export function removeSource(source: Source) {
  removed.add(source.id);
  buffer.removeSource(source.id);
  const sources = state.sources.filter((s) => s !== source);
  set({
    sources,
    ...(state.selected?.source === source.id && { selected: null }),
    ...(sources.length === 0 && { paused: null, ...looking }),
  });
  // It may be gone already; there is nothing to tell the person either way.
  return stream ? api("DELETE", `/api/streams/${stream.id}/tails/${source.id}`).catch(() => {}) : Promise.resolve();
}

/** Changes what a column watches, keeping its place. If the new one fails, the old one stays. */
export async function replaceSource(old: Source, spec: SourceSpec): Promise<void> {
  const same = (["connection", "topic", "from", "offset", "time"] as const).every((k) => spec[k] === old[k]);
  // The filter is applied here in the browser: no need to subscribe again.
  if (same && old.status !== "closed") return setFilter(old, spec.filter);
  const at = state.sources.indexOf(old);
  const back = () => {
    const sources = state.sources.slice(0, -1);
    sources.splice(at, 0, state.sources[state.sources.length - 1]);
    set({ sources });
  };
  // With every slot taken, the old one has to go before the new one can be asked for.
  const full = state.sources.length >= maxSources;
  if (full) await removeSource(old);
  try {
    await addSource(spec);
  } catch (error) {
    // The first error is the one worth showing, so a failure to restore is left to the empty column.
    if (full) await addSource(specOf(old)).then(back, () => {});
    throw error;
  }
  if (!full) removeSource(old);
  back();
}

const specOf = ({ connection, kind, mode, topic, from, offset, time, filter }: SourceSpec): SourceSpec => ({ connection, kind, mode, topic, from, offset, time, filter });

/** Puts a source's column at another place, so that the order can follow the message's way. */
export function moveSource(id: number, to: number) {
  const from = state.sources.findIndex((s) => s.id === id);
  if (from < 0 || from === to || to < 0 || to >= state.sources.length) return;
  const sources = [...state.sources];
  sources.splice(to, 0, ...sources.splice(from, 1));
  set({ sources });
}

export const orderSources = (ids: number[]) => set({ sources: ids.map((id) => state.sources.find((s) => s.id === id)!) });

export function setFilter(source: Source, filter: string) {
  source.filter = filter;
  set({ sources: [...state.sources] });
}

export const togglePause = () => set({ paused: state.paused === null ? buffer.lastSeq : null });

export function clear() {
  buffer.clear();
  set({ paused: null, selected: null });
}

export const setFollow = (follow: string) => set({ follow, selected: null, ...(!follow && { only: false }) });
export const setFlowDraft = (flow: string) => set({ flow });
export const toggleOnly = () => set({ only: !state.only });
export const select = (selected: MessageRow | null) => set({ selected });
export const setDraft = (change: Partial<Draft>) => set({ draft: { ...state.draft, ...change } });

// What was watched when the page closed, per user, for the browser only.
const lastKey = () => `mqdock.last-sources.${queryClient.getQueryData<{ id: number }>(["me"])?.id}`;

export function lastSources(): SourceSpec[] {
  try {
    const specs: unknown = JSON.parse(localStorage.getItem(lastKey()) ?? "[]");
    return Array.isArray(specs) ? specs.slice(0, maxSources) : [];
  } catch {
    return []; // storage is off, or holds something else
  }
}

function remember() {
  if (!state.sources.length) return;
  try {
    localStorage.setItem(lastKey(), JSON.stringify(state.sources.map(specOf)));
  } catch {
    // Storage is off or full: there is just nothing to offer next time.
  }
}

/** Watches the sources again on a new stream: the ones on screen after it was lost, or remembered ones. */
export async function watchAgain(specs: SourceSpec[] = state.sources) {
  const gone = forget();
  set({ sources: [], link: "ok", selected: null });
  await gone; // the old slots must be free before all are asked for again
  const failed: string[] = [];
  for (const s of specs) {
    try {
      await addSource(specOf(s));
    } catch (error) {
      failed.push(`${s.topic}: ${(error as Error).message}`);
    }
  }
  if (failed.length) throw new Error(failed.join(" "));
}

function forget() {
  const gone = drop();
  early = [];
  removed.clear(); // tail numbers start again on a new stream
  buffer.clear();
  return gone;
}

/** Forgets everything, for a change of who is signed in. */
export function reset() {
  forget();
  set({ sources: [], link: "ok", paused: null, ...looking, draft: emptyDraft, flow: null });
}

// Closing or reloading the tab. A browser may cut the event stream before this runs, and then
// lost() has already told the server.
addEventListener("pagehide", () => {
  remember();
  if (stream) lost();
});
