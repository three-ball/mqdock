import { useInfiniteQuery, useQuery } from "@tanstack/react-query";
import { useState } from "react";
import { api, type User } from "../api";
import { AdminOnly, Empty, Page } from "../shell";
import { actions, describe, periods, refused, since, type Entry, type Period } from "./entry";

const pageSize = 100;

export function Audit() {
  return (
    <AdminOnly>
      <Entries />
    </AdminOnly>
  );
}

function Entries() {
  const [user, setUser] = useState("");
  const [action, setAction] = useState("");
  const [period, setPeriod] = useState<Period>("week");
  const users = useQuery({ queryKey: ["users"], queryFn: async () => (await api<{ users: User[] }>("GET", "/api/users")).users });
  const log = useInfiniteQuery({
    queryKey: ["audit", user, action, period],
    initialPageParam: 0,
    queryFn: async ({ pageParam }) => {
      const query = new URLSearchParams({ limit: String(pageSize) });
      if (user) query.set("user", user);
      if (action) query.set("action", action);
      const from = since(period);
      if (from) query.set("since", from);
      if (pageParam) query.set("before", String(pageParam));
      return (await api<{ entries: Entry[] | null }>("GET", `/api/audit?${query}`)).entries ?? [];
    },
    getNextPageParam: (last) => (last.length === pageSize ? last[last.length - 1].id : undefined),
    // Someone opening the log wants what is in it now.
    staleTime: 0,
  });
  const entries = log.data?.pages.flat();

  const filters = (
    <>
      <select className="mq-input" aria-label="User" value={user} onChange={(e) => setUser(e.target.value)}>
        <option value="">All users</option>
        {users.data?.map((u) => (
          <option key={u.id}>{u.username}</option>
        ))}
      </select>
      <select className="mq-input" aria-label="Action" value={action} onChange={(e) => setAction(e.target.value)}>
        <option value="">All actions</option>
        {Object.entries(actions).map(([value, label]) => (
          <option key={value} value={value}>
            {label}
          </option>
        ))}
      </select>
      <select className="mq-input" aria-label="Period" value={period} onChange={(e) => setPeriod(e.target.value as Period)}>
        {Object.entries(periods).map(([value, label]) => (
          <option key={value} value={value}>
            {label}
          </option>
        ))}
      </select>
      <button type="button" className="mq-btn" disabled={log.isFetching} onClick={() => log.refetch()}>
        Refresh
      </button>
    </>
  );

  return (
    <Page title="Audit" actions={filters}>
      {log.isError ? (
        <Empty title="The audit log could not be loaded">
          <p role="alert">{log.error.message}</p>
        </Empty>
      ) : entries?.length === 0 ? (
        <Empty title="Nothing matches">
          <p>No entry has this user, action and period together.</p>
          <button
            type="button"
            className="mq-btn"
            onClick={() => {
              setUser("");
              setAction("");
              setPeriod("all");
            }}
          >
            Clear filters
          </button>
        </Empty>
      ) : (
        entries && (
          <div className="scroll">
            <table className="mq-table audit">
              <caption>Audit log, newest first</caption>
              <colgroup>
                {[170, 110, 150, null, 80, null].map((width, i) => (
                  <col key={i} style={width ? { width } : undefined} />
                ))}
              </colgroup>
              <thead>
                <tr>
                  {["Time", "User", "Action", "Target", "Size", "Detail"].map((h) => (
                    <th key={h}>{h}</th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {entries.map((e) => {
                  const detail = describe(e.detail);
                  return (
                    <tr key={e.id}>
                      <td className="mono">{new Date(e.at).toLocaleString("sv-SE")}</td>
                      <td title={e.username}>{e.username}</td>
                      <td className={refused(e.action) ? "er" : undefined}>{actions[e.action] ?? e.action}</td>
                      <td className="mono" title={e.target}>
                        {e.target}
                      </td>
                      <td className="mono">{typeof e.detail?.size === "number" ? `${e.detail.size} B` : ""}</td>
                      <td className="mu" title={detail}>
                        {detail}
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
            {log.hasNextPage && (
              <p className="older">
                <button type="button" className="mq-btn" disabled={log.isFetchingNextPage} onClick={() => log.fetchNextPage()}>
                  Show older entries
                </button>
              </p>
            )}
          </div>
        )
      )}
    </Page>
  );
}
