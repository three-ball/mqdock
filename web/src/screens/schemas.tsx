import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useEffect, useState, type FormEvent } from "react";
import { api } from "../api";
import { Icon } from "../icons";
import { useMe } from "../session";
import { Empty, Page } from "../shell";

type Nested = { field: string; type: string };
type Decoder = { id: number; connection: string; pattern: string; type: string; nested?: Nested[] };
type Schemas = { files: string[]; types: string[]; decoders: Decoder[] };

/** .proto files, and which message type the payloads of a topic have. */
export function SchemasPage() {
  const role = useMe().data?.role;
  const editor = role === "editor" || role === "admin";
  const client = useQueryClient();
  const all = useQuery({ queryKey: ["schemas"], queryFn: () => api<Schemas>("GET", "/api/schemas"), enabled: editor });
  const connections = useQuery({ queryKey: ["connections"], queryFn: async () => (await api<{ connections: { name: string }[] }>("GET", "/api/connections")).connections });
  const reload = () => client.invalidateQueries({ queryKey: ["schemas"] });
  const upload = useMutation({
    mutationFn: async (chosen: File[]) => {
      const files = Object.fromEntries(await Promise.all(chosen.map(async (f) => [f.name, await f.text()] as const)));
      await api("POST", "/api/schemas", { files });
    },
    onSettled: reload,
  });
  const remove = useMutation({ mutationFn: (path: string) => api("DELETE", path), onSettled: reload });
  const [nested, setNested] = useState<Nested[]>([]);
  const save = useMutation({
    mutationFn: (d: Omit<Decoder, "id">) => api("POST", "/api/decoders", d),
    onSettled: reload,
  });
  useEffect(() => {
    document.title = "Schemas, mqdock";
  }, []);

  const add = (e: FormEvent<HTMLFormElement>) => {
    e.preventDefault();
    const data = new FormData(e.currentTarget);
    save.mutate({
      connection: String(data.get("connection")),
      pattern: String(data.get("pattern")).trim(),
      type: String(data.get("type")),
      nested: nested.filter((n) => n.field.trim()),
    });
  };
  const types = all.data?.types ?? [];
  const change = (i: number, n: Partial<Nested>) => setNested(nested.map((old, j) => (j === i ? { ...old, ...n } : old)));
  const failed = upload.error ?? remove.error ?? all.error;

  return (
    <Page title="Schemas">
      {!editor ? (
        <Empty title="Schemas are for editors">
          <p>Messages on a topic with a schema are shown decoded to everyone who can read it.</p>
        </Empty>
      ) : (
        <div className="scroll pad">
          <div className="mq-form narrow">
            <label className="mq-btn file">
              <Icon name="ad" />
              Upload .proto files
              <input
                type="file"
                className="sr"
                accept=".proto"
                multiple
                onChange={(e) => {
                  if (e.target.files?.length) upload.mutate([...e.target.files]);
                  e.target.value = "";
                }}
              />
            </label>
            <small className="hint">Choose a file together with everything it imports. A file of the same name is replaced.</small>
            {failed && (
              <p className="er" role="alert">
                {failed.message}
              </p>
            )}
            {!!all.data?.files.length && (
              <ul className="mq-saved">
                {all.data.files.map((f) => (
                  <li key={f}>
                    <span className="pick">
                      <b>{f}</b>
                    </span>
                    <button type="button" className="mq-btn mq-btn--icon" aria-label={`Delete ${f}`} title="Delete file" onClick={() => remove.mutate(`/api/schemas/${encodeURIComponent(f)}`)}>
                      <Icon name="x" />
                    </button>
                  </li>
                ))}
              </ul>
            )}
          </div>
          {types.length > 0 && (
            <>
              <h2>Decoded topics</h2>
              {!!all.data?.decoders.length && (
                <ul className="mq-saved narrow">
                  {all.data.decoders.map((d) => (
                    <li key={d.id}>
                      <span className="pick">
                        <b>
                          {d.connection}: {d.pattern}
                        </b>
                        <small>
                          {d.type}
                          {d.nested?.map((n) => `, ${n.field} is ${n.type}`)}
                        </small>
                      </span>
                      <button type="button" className="mq-btn mq-btn--icon" aria-label={`Delete decoder ${d.pattern}`} title="Stop decoding" onClick={() => remove.mutate(`/api/decoders/${d.id}`)}>
                        <Icon name="x" />
                      </button>
                    </li>
                  ))}
                </ul>
              )}
              <form className="mq-form narrow" onSubmit={add}>
                <label>
                  Connection
                  <select className="mq-input" name="connection">
                    {connections.data?.map((c) => <option key={c.name}>{c.name}</option>)}
                  </select>
                </label>
                <label>
                  Topic or pattern
                  <input className="mq-input mono" name="pattern" required spellCheck={false} />
                  <small>MQTT: + and # as in a subscription. Kafka and Redis: * matches any run of characters.</small>
                </label>
                <label>
                  Message type
                  <select className="mq-input" name="type">
                    {types.map((t) => (
                      <option key={t}>{t}</option>
                    ))}
                  </select>
                </label>
                {nested.map((n, i) => (
                  <fieldset key={i} className="mq-field">
                    <label>
                      Bytes field that holds a message
                      <input className="mq-input mono" value={n.field} spellCheck={false} placeholder="no_session_context.payload" onChange={(e) => change(i, { field: e.target.value })} />
                    </label>
                    <label>
                      Its type
                      <select className="mq-input" value={n.type} onChange={(e) => change(i, { type: e.target.value })}>
                        {types.map((t) => (
                          <option key={t}>{t}</option>
                        ))}
                      </select>
                    </label>
                    <button type="button" className="mq-btn" onClick={() => setNested(nested.filter((_, j) => j !== i))}>
                      Remove field
                    </button>
                  </fieldset>
                ))}
                {save.isError && (
                  <p className="er" role="alert">
                    {save.error.message}
                  </p>
                )}
                <div className="mq-actions" style={{ margin: 0 }}>
                  <button type="button" className="mq-btn" onClick={() => setNested([...nested, { field: "", type: types[0] }])}>
                    Add a nested field
                  </button>
                  <button className="mq-btn mq-btn--primary" disabled={save.isPending}>
                    Save decoder
                  </button>
                </div>
              </form>
            </>
          )}
        </div>
      )}
    </Page>
  );
}
