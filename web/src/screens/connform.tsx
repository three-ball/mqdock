import { useMutation, useQueryClient } from "@tanstack/react-query";
import { useState, type FormEvent } from "react";
import { api } from "../api";
import { toInput, type Kind } from "./conninput";

export type Connection = {
  name: string;
  kind: Kind;
  source: "file" | "ui";
  address: string[];
  mode: string;
  publish_allowlist: string[];
  min_role_read: string;
  tls: boolean;
  mqtt_version?: string;
  can_publish: boolean;
  username?: string;
  password_set?: boolean;
  sasl_mechanism?: string;
  ca_set?: boolean;
  client_cert_set?: boolean;
};
export type Result = { ok: boolean; error?: string };

/** A PEM block, typed, pasted or read from a file in the browser. */
function Pem({ name, label, saved }: { name: string; label: string; saved?: boolean }) {
  const [value, setValue] = useState("");
  return (
    <div className="mq-field pem">
      <label htmlFor={name}>{label}</label>
      <textarea
        id={name}
        name={name}
        className="mq-input mono"
        rows={3}
        spellCheck={false}
        autoComplete="off"
        value={value}
        placeholder={saved ? "Saved. Paste to replace." : "-----BEGIN ...-----"}
        onChange={(e) => setValue(e.target.value)}
      />
      {/* The browser's own file button cannot take the theme, so the label is the button. */}
      <label className="mq-btn file">
        Choose file
        <input
          className="sr"
          type="file"
          aria-label={`${label} file`}
          onChange={async (e) => {
            const picker = e.currentTarget;
            const file = picker.files?.[0];
            if (file) setValue(await file.text());
            picker.value = ""; // so that picking the same file again reads it again
          }}
        />
      </label>
    </div>
  );
}

/** The form of a connection saved in mqdock. Without `current` it makes a new one. */
export function ConnectionForm({ current, onSaved }: { current?: Connection; onSaved: (name: string | null) => void }) {
  const client = useQueryClient();
  const [kind, setKind] = useState<Kind>(current?.kind ?? "mqtt");
  const [tls, setTls] = useState(current?.tls ?? false);
  const [mode, setMode] = useState(current?.mode ?? "read-only");
  const path = current && `/api/connections/${encodeURIComponent(current.name)}`;
  const refresh = () => client.invalidateQueries({ queryKey: ["connections"] });

  const test = useMutation({
    mutationFn: (input: unknown) =>
      api<Result>("POST", `/api/connection-test${current ? `?connection=${encodeURIComponent(current.name)}` : ""}`, input),
  });
  const save = useMutation({
    mutationFn: (input: unknown) => api<Connection>(current ? "PUT" : "POST", path ?? "/api/connections", input),
    onSuccess: async (saved) => {
      await refresh();
      onSaved(saved.name);
    },
  });
  const remove = useMutation({
    mutationFn: () => api("DELETE", path!),
    onSuccess: async () => {
      await refresh();
      onSaved(null);
    },
  });
  const busy = test.isPending || save.isPending || remove.isPending;

  const submit = (e: FormEvent<HTMLFormElement>) => {
    e.preventDefault();
    const input = toInput(new FormData(e.currentTarget), kind);
    const testing = (e.nativeEvent as SubmitEvent).submitter?.getAttribute("value") === "test";
    test.reset();
    save.reset();
    if (testing) test.mutate(input);
    else save.mutate(input);
  };
  const failure = save.error ?? test.error ?? remove.error;

  return (
    <form className="mq-form" onSubmit={submit}>
      <div className="r">
        <label>
          Name
          <input className="mq-input" name="name" required defaultValue={current?.name} readOnly={!!current} autoFocus={!current} autoComplete="off" spellCheck={false} />
        </label>
        <label>
          Broker
          <select className="mq-input" value={kind} disabled={!!current} onChange={(e) => setKind(e.target.value as Kind)}>
            <option value="mqtt">MQTT</option>
            <option value="kafka">Kafka</option>
            <option value="redis">Redis</option>
          </select>
        </label>
      </div>
      <label>
        {kind === "kafka" ? "Brokers" : "Address"}
        <input
          className="mq-input mono"
          name="address"
          required
          spellCheck={false}
          defaultValue={current?.address.join(", ")}
          placeholder={kind === "kafka" ? "kafka-1:9092, kafka-2:9092" : kind === "redis" ? "redis:6379" : "emqx:1883"}
        />
      </label>
      <div className="r">
        <label>
          Username
          <input className="mq-input" name="username" autoComplete="off" spellCheck={false} defaultValue={current?.username} />
        </label>
        <label>
          Password
          <input className="mq-input" name="password" type="password" autoComplete="new-password" placeholder={current?.password_set ? "Saved, enter to replace" : ""} />
        </label>
      </div>
      {kind === "redis" ? null : kind === "mqtt" ? (
        <label>
          MQTT version
          <select className="mq-input" name="mqtt_version" defaultValue={current?.mqtt_version ?? "5"}>
            <option>5</option>
            <option>3.1.1</option>
          </select>
        </label>
      ) : (
        <label>
          SASL mechanism
          <select className="mq-input" name="sasl_mechanism" defaultValue={current?.sasl_mechanism ?? "plain"}>
            <option value="plain">PLAIN</option>
            <option value="scram-sha-256">SCRAM-SHA-256</option>
            <option value="scram-sha-512">SCRAM-SHA-512</option>
          </select>
          <small>Used when there is a username.</small>
        </label>
      )}
      <label className="c">
        <input type="checkbox" name="tls" checked={tls} onChange={(e) => setTls(e.target.checked)} />
        Use TLS
      </label>
      {tls && (
        <>
          <Pem name="ca_pem" label="CA certificate" saved={current?.ca_set} />
          {current?.ca_set ? (
            <label className="c">
              <input type="checkbox" name="drop_ca" />
              Remove it and trust the system's certificates
            </label>
          ) : (
            <small className="hint">Empty uses the system's certificates.</small>
          )}
          <Pem name="cert_pem" label="Client certificate (mTLS)" saved={current?.client_cert_set} />
          <Pem name="key_pem" label="Client key (mTLS)" saved={current?.client_cert_set} />
          {current?.client_cert_set && (
            <label className="c">
              <input type="checkbox" name="drop_cert" />
              Remove the client certificate and key
            </label>
          )}
        </>
      )}
      <label>
        Access
        <select className="mq-input" name="mode" value={mode} onChange={(e) => setMode(e.target.value)}>
          <option>read-only</option>
          <option>read-write</option>
        </select>
      </label>
      {mode === "read-write" && (
        <label>
          Topics people can publish to
          <input
            className="mq-input mono"
            name="allow"
            required
            spellCheck={false}
            defaultValue={current?.publish_allowlist.join(", ")}
            placeholder={kind === "mqtt" ? "test/#" : kind === "redis" ? "test:*" : "test.*"}
          />
          <small>Separate patterns with commas. Everything else is blocked on the server.</small>
        </label>
      )}
      <label>
        Who can read messages
        <select className="mq-input" name="min_role_read" defaultValue={current?.min_role_read ?? "viewer"}>
          <option value="viewer">Everyone</option>
          <option value="editor">Editors and admins</option>
        </select>
      </label>
      {current && <p className="hint">If the address or TLS changes, enter the password and client key again.</p>}
      <div role="status">
        {test.isPending && <p className="mq-note">Connecting</p>}
        {test.data && <p className={test.data.ok ? "oktx" : "er"}>{test.data.ok ? "Connected." : test.data.error}</p>}
        {failure && <p className="er">{failure.message}</p>}
      </div>
      <div className="mq-actions">
        <button className="mq-btn mq-btn--primary" value="save" disabled={busy}>
          {current ? "Save changes" : "Add connection"}
        </button>
        <button className="mq-btn" value="test" disabled={busy}>
          Test connection
        </button>
        {current && (
          <button
            type="button"
            className="mq-btn mq-btn--danger"
            disabled={busy}
            onClick={() => window.confirm(`Delete the connection ${current.name}? Sources that use it are closed.`) && remove.mutate()}
          >
            Delete
          </button>
        )}
      </div>
    </form>
  );
}
