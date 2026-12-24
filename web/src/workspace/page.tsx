import { useMutation, useQuery } from "@tanstack/react-query";
import { useNavigate } from "@tanstack/react-router";
import { useEffect, useRef, useState } from "react";
import { Icon } from "../icons";
import { useMe } from "../session";
import { AddSource } from "./addsource";
import { contains, type MessageRow, type Row } from "./buffer";
import { flowFromPath } from "./flowdraft";
import { byPath, isMessage, summary, trace } from "./follow";
import { MessagePanel } from "./panel";
import { pretty } from "./payload";
import { PublishPanel } from "./publish";
import { Sources, clock } from "./sources";
import { ViewsPanel, viewsQuery } from "./views";
import { buffer, clear, maxSources, select, setDraft, setFollow, toggleOnly, togglePause, useWorkspace, watchAgain, orderSources, lastSources, setFlowDraft, type Source } from "./store";
import { Messages } from "./table";

export function Workspace() {
  const { sources, link, paused, follow, only, selected, draft } = useWorkspace();
  const me = useMe();
  const editor = me.data?.role === "editor" || me.data?.role === "admin";
  const [adding, setAdding] = useState<Source | boolean | "views">(false); // a source: that one is being changed
  const [show, setShow] = useState<{ seq: number } | null>(null);
  const search = useRef<HTMLInputElement>(null);
  const again = useMutation({ mutationFn: () => watchAgain() });
  const restore = useMutation({ mutationFn: watchAgain });
  const views = useQuery(viewsQuery);
  const navigate = useNavigate();
  const [refused, setRefused] = useState("");
  useEffect(() => {
    document.title = "Workspace, mqdock";
  }, []);

  const filters = new Map(sources.map((s) => [s.id, s.filter]));
  const held = paused === null ? buffer.rows : buffer.rows.filter((r) => r.seq <= paused);
  const visible: Row[] = held.filter((r) => r.kind === "note" || contains(r.message, filters.get(r.source) ?? ""));
  const hops = trace(visible, sources.map((s) => s.id), follow, selected);
  const ids = sources.map((s) => s.id);
  const sorted = byPath(ids, hops);
  const rows = only && hops.length ? visible.filter((r) => r.kind === "note" || contains(r.message, follow)) : visible;
  const waiting = paused === null ? 0 : buffer.rows.filter((r) => r.kind === "message" && r.seq > paused).length;
  const full = sources.length >= maxSources;
  const current = selected && sources.find((s) => s.id === selected.source);

  const publishing = draft.open && editor; // a template can be published with nothing watched
  const open = (row: MessageRow) => {
    setAdding(false);
    setDraft({ open: false });
    select(row);
  };
  // The panel focuses its topic when it opens; this is for when it is open already.
  const compose = () => {
    setAdding(false);
    setDraft({ open: true });
    document.getElementById("ptopic")?.focus();
  };
  const copy = (row: MessageRow, connection: string) => {
    const m = row.message;
    // Binary keys and header values have no text form to send back.
    const headers = (m.headers ?? []).filter((h) => h.value.text !== undefined).map((h) => ({ key: h.name, value: h.value.text! }));
    setDraft({
      connection,
      topic: m.topic,
      key: m.key?.text ?? "",
      partition: "",
      qos: m.qos ?? 1,
      retain: false,
      headers,
      body: pretty(m.value) === null ? (m.value.text ?? "") : m.value.text!,
      base64: m.value.text === undefined ? m.value.base64 : undefined,
    });
    compose();
  };

  // Shortcuts: / follow, arrows select, space pause, p publish, escape close.
  const keys = useRef<(e: KeyboardEvent) => void>(undefined);
  keys.current = (e) => {
    const target = e.target as HTMLElement;
    if (e.key === "Escape") {
      if (adding) setAdding(false);
      else if (publishing) setDraft({ open: false });
      else if (selected) select(null);
      return;
    }
    if (e.ctrlKey || e.metaKey || e.altKey || target.closest("input, select, textarea, [role=tablist], pre") || sources.length === 0) return;
    if (e.key === "/") {
      e.preventDefault();
      search.current?.focus();
    } else if (e.key === "p" && editor) {
      e.preventDefault();
      compose();
    } else if (e.key === " " && !target.closest("button, a")) {
      e.preventDefault();
      togglePause();
    } else if (e.key === "ArrowUp" || e.key === "ArrowDown") {
      const messages = rows.filter(isMessage);
      const at = messages.findIndex((r) => r.seq === selected?.seq);
      const step = e.key === "ArrowDown" ? 1 : -1;
      const next = messages[at < 0 ? messages.length - 1 : at + step];
      if (!next) return;
      e.preventDefault();
      open(next);
      setShow({ seq: next.seq });
    }
  };
  useEffect(() => {
    const listen = (e: KeyboardEvent) => keys.current!(e);
    addEventListener("keydown", listen);
    return () => removeEventListener("keydown", listen);
  }, []);

  const addButton = (
    <button
      type="button"
      className="mq-btn mq-btn--primary"
      disabled={full}
      title={full ? `A user can watch ${maxSources} sources at once` : undefined}
      onClick={() => {
        select(null);
        setDraft({ open: false });
        setAdding(true);
      }}
    >
      <Icon name="ad" />
      Add source
    </button>
  );

  const openViews = () => {
    select(null);
    setDraft({ open: false });
    setAdding("views");
  };
  const makeFlow = () => {
    const made = flowFromPath(hops, sources, follow);
    if ("error" in made) return setRefused(made.error);
    setFlowDraft(made.yaml);
    navigate({ to: "/flows/$id", params: { id: "draft" } });
  };
  const last = sources.length === 0 ? lastSources() : [];

  return (
    <main className="mq-sheet">
      <header className="mq-top">
        {sources.length === 0 ? (
          <h1>Workspace</h1>
        ) : (
          <>
            <h1 className="sr">Workspace</h1>
            <label className="mq-search mq-grow">
              <Icon name="se" />
              <input
                ref={search}
                aria-label="Follow a value"
                placeholder="Follow a key, id or any value in the payload"
                spellCheck={false}
                value={follow}
                onChange={(e) => {
                  setRefused("");
                  setFollow(e.target.value);
                }}
                onKeyDown={(e) => {
                  if (e.key === "Enter" && hops.length) setShow({ seq: hops[0].seq });
                  if (e.key === "Escape") {
                    e.nativeEvent.stopPropagation();
                    setFollow("");
                    e.currentTarget.blur();
                  }
                }}
              />
              <kbd>/</kbd>
            </label>
            <span className="result" aria-live="polite">
              {follow && summary(hops, sources)}
            </span>
            <button type="button" className="mq-btn" aria-pressed={only} disabled={!hops.length} onClick={toggleOnly}>
              Only this message
            </button>
            <button
              type="button"
              className="mq-btn"
              disabled={sorted.every((id, i) => id === ids[i])}
              title="Put the columns in the order the followed message reached them"
              onClick={() => orderSources(sorted)}
            >
              Sort by path
            </button>
            {editor && (
              <button type="button" className="mq-btn" disabled={hops.length < 2} title="A flow that publishes the first message again and expects the rest" onClick={makeFlow}>
                Make flow
              </button>
            )}
            <button type="button" className="mq-btn" onClick={togglePause} title="The buffer keeps receiving while paused">
              <Icon name={paused === null ? "pa" : "pl"} />
              {paused === null ? "Pause" : `Resume (${waiting.toLocaleString("en-US")} waiting)`}
            </button>
            <button type="button" className="mq-btn mq-btn--icon" aria-label="Clear messages" title="Clear messages" disabled={buffer.rows.length === 0} onClick={clear}>
              <Icon name="cl" />
            </button>
          </>
        )}
        {(sources.length > 0 || publishing) && (
          <button
            type="button"
            className="mq-btn"
            aria-expanded={publishing}
            disabled={!editor}
            title={editor ? "Publish a message (p)" : "Viewers can read messages but not publish."}
            onClick={() => (publishing ? setDraft({ open: false }) : compose())}
          >
            Publish
          </button>
        )}
        {sources.length > 0 && (
          <button type="button" className="mq-btn" aria-expanded={adding === "views"} onClick={openViews}>
            Views
          </button>
        )}
        {addButton}
      </header>
      <div className="main" style={adding || publishing || current ? undefined : { gridColumn: "1 / -1" }}>
        {link !== "ok" && (
          <p className="link" role="status">
            {link === "reconnecting" ? (
              "Connection to mqdock lost. Reconnecting."
            ) : (
              <>
                mqdock stopped this live view.
                <button type="button" className="mq-btn" disabled={again.isPending} onClick={() => again.mutate()}>
                  Watch again
                </button>
              </>
            )}
          </p>
        )}
        {refused && (
          <p className="link er" role="alert">
            {refused}
          </p>
        )}
        {(again.error ?? restore.error) && (
          <p className="link er" role="alert">
            {(again.error ?? restore.error)!.message}
          </p>
        )}
        {sources.length === 0 ? (
          <div className="mq-empty">
            <h2>Pick what to watch</h2>
            <p>
              Add an MQTT topic, a Kafka topic or a Redis channel. Messages from every source land in one list, ordered by the time mqdock received them, so you can follow one message from broker to broker.
            </p>
            <div className="mq-actions">
              {addButton}
              {last.length > 0 && (
                <button type="button" className="mq-btn" disabled={restore.isPending} title={last.map((s) => s.topic).join(", ")} onClick={() => restore.mutate(last)}>
                  {last.length === 1 ? "Watch the last source again" : `Watch the last ${last.length} sources again`}
                </button>
              )}
              {!!views.data?.length && (
                <button type="button" className="mq-btn" onClick={openViews}>
                  Open a saved view
                </button>
              )}
            </div>
          </div>
        ) : (
          <>
            <Sources sources={sources} rows={held} hops={hops} follow={follow} paused={paused !== null} onEdit={(s) => {
              select(null);
              setDraft({ open: false });
              setAdding(s);
            }} />
            {rows.length === 0 ? (
              <div className="mq-empty">
                <h2>Listening since {clock(Math.min(...sources.map((s) => s.since))).slice(0, 8)}</h2>
                <p>
                  {held.length > 0
                    ? "No message matches the filters."
                    : sources.some((s) => s.filter)
                      ? "Nothing that matches the filters has arrived yet."
                      : "No messages yet. Check that something is sending to these topics. Kafka sources started from latest do not show older messages."}
                </p>
              </div>
            ) : (
              <Messages rows={rows} sources={sources} dropped={buffer.dropped} follow={follow} hops={hops} selected={selected?.seq} onSelect={open} show={show} />
            )}
          </>
        )}
      </div>
      {adding === "views" ? (
        <ViewsPanel sources={sources} onClose={() => setAdding(false)} />
      ) : adding ? (
        <AddSource key={adding === true ? "new" : adding.id} source={adding === true ? undefined : adding} onClose={() => setAdding(false)} />
      ) : publishing ? (
        <PublishPanel draft={draft} onClose={() => setDraft({ open: false })} />
      ) : (
        current && (
          <MessagePanel
            key={selected.seq}
            row={selected}
            source={current}
            onClose={() => select(null)}
            onFollow={selected.message.key?.text && selected.message.key.text !== follow ? () => {
              const key = selected.message.key!.text!;
              setFollow(key);
              select(selected);
            } : undefined}
            onCopy={editor ? () => copy(selected, current.connection) : undefined}
          />
        )
      )}
    </main>
  );
}
