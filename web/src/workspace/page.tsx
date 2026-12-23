import { useMutation } from "@tanstack/react-query";
import { useEffect, useState } from "react";
import { Icon } from "../icons";
import { AddSource } from "./addsource";
import { contains, type Row } from "./buffer";
import { Sources, clock } from "./sources";
import { buffer, clear, maxSources, togglePause, useWorkspace, watchAgain } from "./store";
import { Messages } from "./table";

export function Workspace() {
  const { sources, link, paused } = useWorkspace();
  const [adding, setAdding] = useState(false);
  const again = useMutation({ mutationFn: watchAgain });
  useEffect(() => {
    document.title = "Workspace, mqdock";
  }, []);

  const filters = new Map(sources.map((s) => [s.id, s.filter]));
  const held = paused === null ? buffer.rows : buffer.rows.filter((r) => r.seq <= paused);
  const rows: Row[] = held.filter((r) => r.kind === "note" || contains(r.message, filters.get(r.source) ?? ""));
  const waiting = paused === null ? 0 : buffer.rows.filter((r) => r.kind === "message" && r.seq > paused).length;
  const full = sources.length >= maxSources;

  const addButton = (
    <button
      type="button"
      className="mq-btn mq-btn--primary"
      disabled={full}
      title={full ? `A user can watch ${maxSources} sources at once` : undefined}
      onClick={() => setAdding(true)}
    >
      <Icon name="ad" />
      Add source
    </button>
  );

  return (
    <main className="mq-sheet">
      <header className="mq-top">
        <h1>Workspace</h1>
        {sources.length > 0 && (
          <>
            <button type="button" className="mq-btn" onClick={togglePause} title="The buffer keeps receiving while paused">
              <Icon name={paused === null ? "pa" : "pl"} />
              {paused === null ? "Pause" : `Resume (${waiting.toLocaleString("en-US")} waiting)`}
            </button>
            <button type="button" className="mq-btn mq-btn--icon" aria-label="Clear messages" title="Clear messages" disabled={buffer.rows.length === 0} onClick={clear}>
              <Icon name="cl" />
            </button>
          </>
        )}
        {addButton}
      </header>
      <div className="main" style={adding ? undefined : { gridColumn: "1 / -1" }}>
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
        {again.isError && (
          <p className="link er" role="alert">
            {again.error.message}
          </p>
        )}
        {sources.length === 0 ? (
          <div className="mq-empty">
            <h2>Pick what to watch</h2>
            <p>
              Add an MQTT topic or a Kafka topic. Messages from every source land in one list, ordered by the time mqdock received them, so you can follow one message from broker to broker.
            </p>
            <div className="mq-actions">{addButton}</div>
          </div>
        ) : (
          <>
            <Sources sources={sources} paused={paused !== null} />
            {rows.length === 0 ? (
              <div className="mq-empty">
                <h2>Listening since {clock(Math.min(...sources.map((s) => s.since))).slice(0, 8)}</h2>
                <p>
                  {held.length > 0
                    ? "No message matches the filters."
                    : "No messages yet. Check that something is sending to these topics. Kafka sources started from latest do not show older messages."}
                </p>
              </div>
            ) : (
              <Messages rows={rows} sources={sources} dropped={buffer.dropped} />
            )}
          </>
        )}
      </div>
      {adding && <AddSource onClose={() => setAdding(false)} />}
    </main>
  );
}
