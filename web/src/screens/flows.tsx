import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Link, useNavigate, useParams } from "@tanstack/react-router";
import { useEffect, useState } from "react";
import { api } from "../api";
import { Icon } from "../icons";
import { useMe } from "../session";
import { Empty, Page } from "../shell";
import { Json } from "../workspace/json";
import { useWorkspace } from "../workspace/store";
import type { Connection } from "./connform";
import { FlowDiagram } from "./flowdiagram";
import { median, path, type FlowStep, type RunStep, type RunSummary } from "./runview";

type Flow = { id: number; name: string; yaml?: string; steps: FlowStep[]; runs: RunSummary[] };
type Run = RunSummary & { steps: RunStep[]; can_cancel: boolean };

const skeleton = `name: new-flow
steps:
  - id: send
    publish:
      conn: emqx
      topic: test/device/{{run_id}}/telemetry
      payload: '{"run":"{{run_id}}"}'
  - id: arrived
    expect:
      conn: kafka
      topic: device.telemetry
      match: { jsonpath: { $.run: "{{run_id}}" } }
      within: 2s
timeout: 30s
`;

const useEditor = () => {
  const role = useMe().data?.role;
  return role === "editor" || role === "admin";
};

const when = (at: string) => new Date(at).toLocaleString("en-GB", { day: "numeric", month: "short", hour: "2-digit", minute: "2-digit", second: "2-digit" });
const ms = (n: number) => `${n.toLocaleString("en-US", { maximumFractionDigits: n < 10 ? 1 : 0 })} ms`;

function Status({ status }: { status: string }) {
  if (status === "running") return <span className="mu">Running</span>;
  const ok = status === "passed";
  return (
    <span className={`mq-status ${ok ? "is-ok" : "er"}`}>
      <Icon name={ok ? "ck" : "x"} />
      {status.charAt(0).toUpperCase() + status.slice(1)}
    </span>
  );
}

export function Flows() {
  const editor = useEditor();
  const navigate = useNavigate();
  const flows = useQuery({ queryKey: ["flows"], queryFn: async () => (await api<{ flows: Flow[] }>("GET", "/api/flows")).flows });
  const actions = editor && (
    <Link className="mq-btn mq-btn--primary" to="/flows/$id" params={{ id: "new" }}>
      <Icon name="ad" />
      New flow
    </Link>
  );
  const open = (f: Flow) => navigate({ to: "/flows/$id", params: { id: String(f.id) } });
  return (
    <Page title="Flows" actions={actions}>
      {flows.isError ? (
        <Empty title="Flows could not be loaded">
          <p role="alert">{flows.error.message}</p>
        </Empty>
      ) : !flows.data ? null : flows.data.length === 0 ? (
        <Empty title="No flows yet">
          <p>A flow publishes a message and checks that it arrives where it should, in time.</p>
        </Empty>
      ) : (
        <div className="scroll">
          <table className="mq-table">
            <caption>Flows</caption>
            <thead>
              <tr>
                {["Name", "Path", "Last result", "Median time", "Last run"].map((h) => (
                  <th key={h}>{h}</th>
                ))}
              </tr>
            </thead>
            <tbody>
              {flows.data.map((f) => {
                const last = f.runs[0];
                const typical = median(f.runs);
                return (
                  <tr key={f.id} tabIndex={0} onClick={() => open(f)} onKeyDown={(e) => e.key === "Enter" && open(f)}>
                    <td>
                      <b>{f.name}</b>
                    </td>
                    <td className="mu">{path(f.steps).join(" to ")}</td>
                    <td>{last ? <Status status={last.status} /> : <span className="mu">Not run</span>}</td>
                    <td className="mono">{typical === null ? "" : ms(typical)}</td>
                    <td className="mu">{last ? when(last.started_at) : "Never"}</td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      )}
    </Page>
  );
}

export function FlowPage() {
  const { id } = useParams({ strict: false }) as { id: string };
  const flow = useQuery({ queryKey: ["flows", id], queryFn: () => api<Flow>("GET", `/api/flows/${encodeURIComponent(id)}`), enabled: id !== "new" && id !== "draft" });
  const made = useWorkspace().flow;
  if (id === "new") return <FlowDetail key="new" />;
  if (id === "draft") return <FlowDetail key="draft" draft={made ?? undefined} />; // from a followed path
  if (flow.isError)
    return (
      <Page title="Flow">
        <Empty title="The flow could not be loaded">
          <p role="alert">{flow.error.message}</p>
          <Link className="mq-btn" to="/flows">
            All flows
          </Link>
        </Empty>
      </Page>
    );
  return flow.data ? <FlowDetail key={id} flow={flow.data} /> : <Page title="Flow">{null}</Page>;
}

function describe(s: FlowStep) {
  if (s.kind === "wait") return ["Wait", ms(s.wait_ms ?? 0)];
  const within = s.within_ms ? `, within ${s.within_ms / 1000} s` : "";
  return [s.kind === "publish" ? "Publish" : s.key ? "Expect a key" : "Expect a message", `${s.conn}, ${s.topic}${within}`];
}

function FlowDetail({ flow, draft }: { flow?: Flow; draft?: string }) {
  const editor = useEditor();
  const client = useQueryClient();
  const navigate = useNavigate();
  const [tab, setTab] = useState(flow ? "Steps" : "YAML");
  const [yaml, setYaml] = useState(flow?.yaml ?? draft ?? skeleton);
  const [picked, setPicked] = useState<string | null>(null);
  const runID = picked ?? flow?.runs[0]?.id;
  const run = useQuery({
    queryKey: ["run", runID],
    queryFn: () => api<Run>("GET", `/api/runs/${runID}`),
    enabled: !!runID,
    // The run goes on by itself on the server: ask until it has ended.
    refetchInterval: (q) => (q.state.data?.status === "running" ? 500 : false),
  });
  const connections = useQuery({
    queryKey: ["connections"],
    queryFn: async () => (await api<{ connections: Connection[] }>("GET", "/api/connections")).connections,
  });
  const kinds = Object.fromEntries((connections.data ?? []).map((c) => [c.name, c.kind]));
  const running = run.data?.status === "running";
  // The history and the list show the outcome once the run has one.
  const status = run.data?.status;
  useEffect(() => {
    if (status && status !== "running") client.invalidateQueries({ queryKey: ["flows"] });
  }, [status, client]);

  const start = useMutation({
    mutationFn: () => api<{ id: string }>("POST", `/api/flows/${flow!.id}/runs`),
    onSuccess: async (r) => {
      setPicked(r.id);
      setTab("Steps");
      await client.invalidateQueries({ queryKey: ["flows"] });
    },
  });
  const cancel = useMutation({ mutationFn: () => api("DELETE", `/api/runs/${runID}`) });
  const save = useMutation({
    mutationFn: () => api<Flow>(flow ? "PUT" : "POST", flow ? `/api/flows/${flow.id}` : "/api/flows", { yaml }),
    onSuccess: async (saved) => {
      await client.invalidateQueries({ queryKey: ["flows"] });
      if (!flow) await navigate({ to: "/flows/$id", params: { id: String(saved.id) } });
    },
  });
  const remove = useMutation({
    mutationFn: () => api("DELETE", `/api/flows/${flow!.id}`),
    onSuccess: async () => {
      client.removeQueries({ queryKey: ["flows"] });
      await navigate({ to: "/flows" });
    },
  });
  const failure = start.error ?? cancel.error;
  const changed = flow && yaml !== flow.yaml;

  const actions = (
    <>
      <Link className="mq-btn" to="/flows">
        All flows
      </Link>
      {flow && (
        <>
          <a className="mq-btn" href={`/api/flows/${flow.id}/export`} download={`${flow.name}.yaml`}>
            Export YAML
          </a>
          {!editor ? (
            <span className="mq-note">
              <Icon name="lk" />
              Viewers cannot run flows
            </span>
          ) : running ? (
            <button type="button" className="mq-btn" disabled={!run.data?.can_cancel || cancel.isPending} onClick={() => cancel.mutate()}>
              <Icon name="x" />
              Cancel run
            </button>
          ) : (
            <button type="button" className="mq-btn mq-btn--primary" disabled={start.isPending || changed} title={changed ? "Save the YAML first" : undefined} onClick={() => start.mutate()}>
              <Icon name="pl" />
              Run flow
            </button>
          )}
        </>
      )}
    </>
  );

  const total = run.data && (running ? "Running" : <Status status={run.data.status} />);
  return (
    <Page title={flow ? flow.name : "New flow"} actions={actions}>
      {flow && <FlowDiagram steps={flow.steps} run={run.data?.steps} kinds={kinds} />}
      <div className="mq-bar">
        <div role="tablist" aria-label="Flow">
          {(flow ? ["Steps", "YAML", "History"] : ["YAML"]).map((t) => (
            <button key={t} type="button" role="tab" aria-selected={t === tab} onClick={() => setTab(t)}>
              {t}
            </button>
          ))}
        </div>
        <span role="status" className="outcome">
          {total ?? (flow && "Not run yet")}
          {run.data && !running && <span className="mu"> in {ms(run.data.duration_ms)}, {when(run.data.started_at)}</span>}
        </span>
        {failure && (
          <span className="er" role="alert">
            {failure.message}
          </span>
        )}
      </div>
      {tab === "Steps" && flow && (
        <div className="scroll">
          <ol className="mq-steps">
            {flow.steps.map((s) => {
              const r = run.data?.steps.find((x) => x.id === s.id);
              const [title, detail] = describe(s);
              const done = r && r.status !== "pending";
              return (
                <li key={s.id} className={r?.status === "passed" ? "ok1" : r?.status === "failed" ? "no1" : ""}>
                  <Icon name={r?.status === "passed" ? "ck" : r?.status === "failed" ? "x" : running && !done ? "sp" : "wt"} />
                  <b>
                    {title} <span className="mu">{s.id}</span>
                  </b>
                  <em>{r?.status === "skipped" ? "Skipped" : done && r.latency_ms ? ms(r.latency_ms) : ""}</em>
                  <p className="mono">{detail}</p>
                  {r?.error && <p className="er">{r.error}</p>}
                  {r?.message && (
                    <details>
                      <summary>Received message</summary>
                      <pre>
                        <Json text={JSON.stringify(r.message, null, 2)} />
                      </pre>
                    </details>
                  )}
                </li>
              );
            })}
          </ol>
        </div>
      )}
      {tab === "YAML" && (
        <div className="scroll pad">
          <textarea className="mq-input mono yaml" aria-label="Flow YAML" rows={22} spellCheck={false} readOnly={!editor} value={yaml} onChange={(e) => setYaml(e.target.value)} />
          {save.isError && (
            <p className="er" role="alert">
              {save.error.message}
            </p>
          )}
          {save.isSuccess && !changed && (
            <p className="oktx" role="status">
              Saved.
            </p>
          )}
          {editor && (
            <div className="mq-actions">
              <button type="button" className="mq-btn mq-btn--primary" disabled={save.isPending} onClick={() => save.mutate()}>
                Save flow
              </button>
              <label className="mq-btn file">
                Import a file
                <input
                  className="sr"
                  type="file"
                  accept=".yaml,.yml"
                  onChange={async (e) => {
                    const picker = e.currentTarget;
                    const file = picker.files?.[0];
                    if (file) setYaml(await file.text());
                    picker.value = "";
                  }}
                />
              </label>
              {flow && (
                <button
                  type="button"
                  className="mq-btn mq-btn--danger"
                  disabled={remove.isPending}
                  onClick={() => window.confirm(`Delete ${flow.name} and its history?`) && remove.mutate()}
                >
                  Delete flow
                </button>
              )}
            </div>
          )}
        </div>
      )}
      {tab === "History" && flow && (
        <div className="scroll">
          {flow.runs.length === 0 ? (
            <p className="hint pad">This flow has not run yet.</p>
          ) : (
            <table className="mq-table">
              <caption>Runs</caption>
              <thead>
                <tr>
                  {["Result", "Started", "Run by", "Total"].map((h) => (
                    <th key={h}>{h}</th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {flow.runs.map((r) => {
                  const show = () => {
                    setPicked(r.id);
                    setTab("Steps");
                  };
                  return (
                    <tr key={r.id} tabIndex={0} aria-selected={r.id === runID} onClick={show} onKeyDown={(e) => e.key === "Enter" && show()}>
                      <td>
                        <Status status={r.status} />
                      </td>
                      <td className="mu">{when(r.started_at)}</td>
                      <td>{r.username}</td>
                      <td className="mono">{r.status === "running" ? "" : ms(r.duration_ms)}</td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          )}
        </div>
      )}
    </Page>
  );
}
