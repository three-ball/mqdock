import { useMutation, useQuery } from "@tanstack/react-query";
import { useState } from "react";
import { api } from "../api";
import { Icon } from "../icons";
import { useMe } from "../session";
import { Empty, Page } from "../shell";
import { Side } from "./side";

type Connection = {
  name: string;
  kind: "mqtt" | "kafka";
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
};
type Result = { ok: boolean; error?: string };

const broker = (c: Connection) => (c.kind === "mqtt" ? `MQTT ${c.mqtt_version || "5"}` : "Kafka");

export function Connections() {
  const admin = useMe().data?.role === "admin";
  const list = useQuery({
    queryKey: ["connections"],
    queryFn: async () => (await api<{ connections: Connection[] }>("GET", "/api/connections")).connections,
  });
  const [open, setOpen] = useState<string | null>(null);
  // Only what was tested since this page was opened; the server keeps no status.
  const [results, setResults] = useState<Record<string, Result>>({});
  const run = useMutation({
    mutationFn: (name: string) => api<Result>("POST", `/api/connections/${encodeURIComponent(name)}/test`),
    onSuccess: (result, name) => setResults((all) => ({ ...all, [name]: result })),
  });
  const current = list.data?.find((c) => c.name === open);
  const testing = (name: string) => run.isPending && run.variables === name;

  const status = (name: string) => {
    if (testing(name)) return <span className="mu">Connecting</span>;
    const result = results[name];
    if (!result) return <span className="mu">Not tested</span>;
    return (
      <span className={`mq-status ${result.ok ? "is-ok" : "er"}`} title={result.error}>
        <Icon name={result.ok ? "ck" : "x"} />
        {result.ok ? "Connected" : "Failed"}
      </span>
    );
  };

  const side = current && (
    <Side title={current.name} label="Connection" wide onClose={() => setOpen(null)}>
      <dl>
        {[
          ["Broker", broker(current)],
          ["Address", current.address.join(", ")],
          ["TLS", current.tls ? "Yes" : "No"],
          ...(admin ? [["Username", current.username || "None"], ["Password", current.password_set ? "Set" : "None"]] : []),
          ["Access", current.mode],
          ["Can publish to", current.mode === "read-write" ? current.publish_allowlist.join(", ") || "Nothing" : "Nothing"],
          ["Who can read", current.min_role_read === "viewer" ? "Everyone" : "Editors and admins"],
        ].map(([name, value]) => (
          <div key={name}>
            <dt>{name}</dt>
            <dd>{value}</dd>
          </div>
        ))}
      </dl>
      <p className="hint">Defined in connections.yaml on the server. Change it there and restart mqdock.</p>
      {admin && (
        <>
          <div role="status">
            {testing(current.name) ? (
              <p className="mq-note">Connecting</p>
            ) : (
              results[current.name] && (
                <p className={results[current.name].ok ? "oktx" : "er"}>{results[current.name].ok ? "Connected." : results[current.name].error}</p>
              )
            )}
            {run.isError && run.variables === current.name && <p className="er">{run.error.message}</p>}
          </div>
          <div className="mq-actions">
            <button type="button" className="mq-btn" disabled={run.isPending} onClick={() => run.mutate(current.name)}>
              Test connection
            </button>
          </div>
        </>
      )}
    </Side>
  );

  return (
    <Page title="Connections" side={side}>
      {list.isError ? (
        <Empty title="Connections could not be loaded">
          <p role="alert">{list.error.message}</p>
        </Empty>
      ) : list.data?.length === 0 ? (
        <Empty title="No connections">
          <p>There is no connection you can read. An admin adds them in connections.yaml.</p>
        </Empty>
      ) : (
        list.data && (
          <div className="scroll">
            <table className="mq-table">
              <caption>Connections</caption>
              <thead>
                <tr>
                  {["Name", "Broker", "Access", "Can publish to", "Defined in", ...(admin ? ["Status"] : [])].map((h) => (
                    <th key={h}>{h}</th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {list.data.map((c) => (
                  <tr key={c.name} tabIndex={0} aria-selected={c.name === open} onClick={() => setOpen(c.name)} onKeyDown={(e) => e.key === "Enter" && setOpen(c.name)}>
                    <td>
                      <b>{c.name}</b>
                    </td>
                    <td>{broker(c)}</td>
                    <td>{c.mode}</td>
                    <td className="mono">{(c.mode === "read-write" && c.publish_allowlist.join(", ")) || <span className="mu">Nothing</span>}</td>
                    <td className="mu">{c.source === "file" ? "Config file" : "mqdock"}</td>
                    {admin && <td>{status(c.name)}</td>}
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )
      )}
    </Page>
  );
}
