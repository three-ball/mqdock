import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { api } from "../api";
import { Icon } from "../icons";
import { useMe } from "../session";
import { setFollow, watchAgain, type Source, type SourceSpec, type Start } from "./store";

type SavedSource = { connection: string; topic: string; from?: Start; filter?: string };
type View = { id: number; name: string; sources: SavedSource[] };
type Connection = { name: string; kind: SourceSpec["kind"]; mode: string };

export const viewsQuery = { queryKey: ["views"], queryFn: async () => (await api<{ views: View[] }>("GET", "/api/views")).views };

/** Opens the team's saved views, and saves the columns on screen as one. */
export function ViewsPanel({ sources, onClose }: { sources: Source[]; onClose: () => void }) {
  const me = useMe();
  const editor = me.data?.role === "editor" || me.data?.role === "admin";
  const queryClient = useQueryClient();
  const views = useQuery(viewsQuery);
  const reload = () => queryClient.invalidateQueries({ queryKey: viewsQuery.queryKey });
  const remove = useMutation({ mutationFn: (id: number) => api("DELETE", `/api/views/${id}`), onSettled: reload });
  const open = useMutation({
    mutationFn: async (view: View) => {
      const { connections } = await api<{ connections: Connection[] }>("GET", "/api/connections");
      // A connection that is gone keeps its name, so that the server says which one failed.
      const specs = view.sources.map(({ connection, topic, from, filter }): SourceSpec => {
        const c = connections.find((c) => c.name === connection);
        return { connection, topic, kind: c?.kind ?? "mqtt", mode: c?.mode ?? "", from: c?.kind === "kafka" ? (from ?? "latest") : undefined, filter: filter ?? "" };
      });
      setFollow("");
      await watchAgain(specs);
    },
    onSuccess: onClose,
  });
  const save = useMutation({
    mutationFn: async (name: string) => {
      // An offset or a time is for this once; only latest and earliest mean the same later.
      const kept = sources.map(({ connection, topic, from, filter }) => ({ connection, topic, filter, from: from === "latest" || from === "earliest" ? from : undefined }));
      await api("POST", "/api/views", { name, sources: kept });
      await reload();
    },
  });
  const failed = open.error ?? remove.error ?? views.error;

  return (
    <aside className="mq-panel" aria-label="Views" onKeyDown={(e) => e.key === "Escape" && onClose()}>
      <header>
        <h2>Views</h2>
        <button type="button" className="mq-btn mq-btn--icon" aria-label="Close" title="Close" onClick={onClose} autoFocus>
          <Icon name="x" />
        </button>
      </header>
      {views.data?.length === 0 && <p className="hint">No view is saved yet.</p>}
      {!!views.data?.length && (
        <section className="mq-saved" aria-label="Saved views">
          <ul>
            {views.data.map((v) => (
              <li key={v.id}>
                <button type="button" className="pick" disabled={open.isPending} title={v.sources.map((s) => s.topic).join("\n")} onClick={() => open.mutate(v)}>
                  <b>{v.name}</b>
                  <small>{v.sources.length === 1 ? "1 source" : `${v.sources.length} sources`}</small>
                </button>
                {editor && (
                  <button type="button" className="mq-btn mq-btn--icon" aria-label={`Delete view ${v.name}`} title="Delete for the whole team" onClick={() => remove.mutate(v.id)}>
                    <Icon name="x" />
                  </button>
                )}
              </li>
            ))}
          </ul>
        </section>
      )}
      {failed && (
        <p className="er" role="alert">
          {failed.message}
        </p>
      )}
      {editor && sources.length > 0 && (
        <form
          className="mq-form"
          onSubmit={(e) => {
            e.preventDefault();
            save.mutate(String(new FormData(e.currentTarget).get("name")).trim());
          }}
        >
          <label>
            Save these columns as
            <input className="mq-input" name="name" required maxLength={80} spellCheck={false} />
            <small>The whole team sees it. A view of the same name is replaced.</small>
          </label>
          {save.isError && (
            <p className="er" role="alert">
              {save.error.message}
            </p>
          )}
          <div className="mq-actions" style={{ margin: 0 }}>
            <button className="mq-btn mq-btn--primary" disabled={save.isPending}>
              Save view
            </button>
          </div>
        </form>
      )}
    </aside>
  );
}
