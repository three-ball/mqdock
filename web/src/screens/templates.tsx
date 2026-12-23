import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useNavigate } from "@tanstack/react-router";
import { useEffect, useState, type FormEvent } from "react";
import { api } from "../api";
import { Icon } from "../icons";
import { useMe } from "../session";
import { Empty, Page } from "../shell";
import { setDraft } from "../workspace/store";

export type Template = { id: number; name: string; body: string };

export const useTemplates = () =>
  useQuery({ queryKey: ["templates"], queryFn: async () => (await api<{ templates: Template[] }>("GET", "/api/templates")).templates });

const render = (body: string) => api<{ body: string }>("POST", "/api/render", { body });

export function Templates() {
  const role = useMe().data?.role;
  const editor = role === "editor" || role === "admin";
  const list = useTemplates();
  const [picked, setPicked] = useState<number | "new" | null>(null);
  // Kept here: saving a new template replaces its form with the saved one's.
  const [saved, setSaved] = useState<number | null>(null);
  const current = picked === "new" ? undefined : (list.data?.find((t) => t.id === picked) ?? list.data?.[0]);
  const actions = editor && (
    <button type="button" className="mq-btn mq-btn--primary" onClick={() => setPicked("new")}>
      <Icon name="ad" />
      New template
    </button>
  );
  return (
    <Page title="Templates" actions={actions}>
      {list.isError ? (
        <Empty title="Templates could not be loaded">
          <p role="alert">{list.error.message}</p>
        </Empty>
      ) : !list.data ? null : list.data.length === 0 && picked !== "new" ? (
        <Empty title="No templates yet">
          <p>Save a payload you send often, then reuse it when publishing or in a flow.</p>
        </Empty>
      ) : (
        <div className="mq-split">
          <div className="scroll">
            {list.data.map((t) => (
              <button key={t.id} type="button" className="mq-pick" aria-pressed={t === current} onClick={() => setPicked(t.id)}>
                {t.name}
              </button>
            ))}
          </div>
          <div className="scroll pad">
            <TemplateForm
              key={current?.id ?? "new"}
              current={current}
              editor={editor}
              saved={saved !== null && saved === current?.id}
              onSaved={(id) => {
                setSaved(id);
                setPicked(id);
              }}
            />
          </div>
        </div>
      )}
    </Page>
  );
}

type FormProps = { current?: Template; editor: boolean; saved: boolean; onSaved: (id: number | null) => void };

function TemplateForm({ current, editor, saved, onSaved }: FormProps) {
  const client = useQueryClient();
  const navigate = useNavigate();
  const [name, setName] = useState(current?.name ?? "");
  const [body, setBody] = useState(current?.body ?? "{\n  \n}");
  // The server fills the variables, so the preview shows what would really be sent.
  const [preview, setPreview] = useState<{ text: string; bad?: boolean }>({ text: "" });
  useEffect(() => {
    if (!editor) return;
    let stale = false;
    const t = setTimeout(() => {
      render(body).then(
        (r) => stale || setPreview({ text: r.body }),
        (e: Error) => stale || setPreview({ text: e.message, bad: true }),
      );
    }, 300);
    return () => {
      stale = true;
      clearTimeout(t);
    };
  }, [body, editor]);

  const refresh = () => client.invalidateQueries({ queryKey: ["templates"] });
  const save = useMutation({
    mutationFn: () => api<Template>(current ? "PUT" : "POST", current ? `/api/templates/${current.id}` : "/api/templates", { name, body }),
    onSuccess: async (saved) => {
      await refresh();
      onSaved(saved.id);
    },
  });
  const remove = useMutation({
    mutationFn: () => api("DELETE", `/api/templates/${current!.id}`),
    onSuccess: async () => {
      await refresh();
      onSaved(null);
    },
  });
  const use = useMutation({
    mutationFn: () => render(body),
    onSuccess: (r) => {
      setDraft({ open: true, body: r.body, base64: undefined });
      return navigate({ to: "/workspace" });
    },
  });
  const failure = save.error ?? remove.error ?? use.error;
  const submit = (e: FormEvent) => {
    e.preventDefault();
    save.mutate();
  };

  return (
    <form className="mq-form narrow" onSubmit={submit}>
      <label>
        Name
        <input className="mq-input" required maxLength={100} readOnly={!editor} autoFocus={!current} value={name} onChange={(e) => setName(e.target.value)} />
      </label>
      <label>
        Payload
        <textarea className="mq-input mono" rows={10} spellCheck={false} readOnly={!editor} value={body} onChange={(e) => setBody(e.target.value)} />
        <small>Variables: {"{{uuid}}, {{now}}, {{run_id}}, {{random_mac}}, {{env.NAME}}"}</small>
      </label>
      {editor && (
        <div className="mq-field">
          Preview
          <pre className={preview.bad ? "er" : undefined}>{preview.text}</pre>
        </div>
      )}
      {failure && (
        <p className="er" role="alert">
          {failure.message}
        </p>
      )}
      {saved && current?.body === body && current.name === name && (
        <p className="oktx" role="status">
          Saved.
        </p>
      )}
      {editor && (
        <div className="mq-actions">
          <button className="mq-btn mq-btn--primary" disabled={save.isPending}>
            Save template
          </button>
          <button type="button" className="mq-btn" disabled={use.isPending} onClick={() => use.mutate()}>
            Use in Publish
          </button>
          {current && (
            <button
              type="button"
              className="mq-btn mq-btn--danger"
              disabled={remove.isPending}
              onClick={() => window.confirm(`Delete ${current.name}? Flows that use this template will fail until you change them.`) && remove.mutate()}
            >
              Delete template
            </button>
          )}
        </div>
      )}
    </form>
  );
}
