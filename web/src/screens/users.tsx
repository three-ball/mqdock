import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useState, type FormEvent } from "react";
import { api, type Role, type User } from "../api";
import { Icon } from "../icons";
import { useMe } from "../session";
import { AdminOnly, Empty, Page } from "../shell";
import { Side } from "./side";

const roles: Role[] = ["viewer", "editor", "admin"];
type Change = { role?: Role; password?: string; disabled?: boolean };

export function Users() {
  return (
    <AdminOnly>
      <UserList />
    </AdminOnly>
  );
}

function UserList() {
  const me = useMe().data!;
  const client = useQueryClient();
  const users = useQuery({ queryKey: ["users"], queryFn: async () => (await api<{ users: User[] }>("GET", "/api/users")).users });
  const [panel, setPanel] = useState<"add" | User | null>(null);
  const update = useMutation({
    mutationFn: ({ id, change }: { id: number; change: Change }) => api<User>("PATCH", `/api/users/${id}`, change),
    onSuccess: (_, { id }) => {
      setPanel(null);
      // A change to oneself ends the session: this brings up the sign-in screen.
      return client.invalidateQueries({ queryKey: id === me.id ? ["me"] : ["users"] });
    },
  });
  const create = useMutation({
    mutationFn: (user: { username: string; password: string; role: string }) => api<User>("POST", "/api/users", user),
    onSuccess: () => {
      setPanel(null);
      return client.invalidateQueries({ queryKey: ["users"] });
    },
  });
  const show = (next: "add" | User | null) => {
    create.reset();
    update.reset();
    setPanel(next);
  };

  const submit = (e: FormEvent<HTMLFormElement>) => {
    e.preventDefault();
    const data = new FormData(e.currentTarget);
    const password = String(data.get("password"));
    if (panel === "add") create.mutate({ username: String(data.get("username")).trim(), password, role: String(data.get("role")) });
    else update.mutate({ id: panel!.id, change: { password } });
  };
  const failure = panel === "add" ? create.error : update.error;

  const side = panel && (
    <Side title={panel === "add" ? "Add user" : "Set password"} label={panel === "add" ? "Add user" : "Set password"} onClose={() => show(null)}>
      <form className="mq-form" onSubmit={submit} key={panel === "add" ? "add" : panel.id}>
        {panel === "add" ? (
          <label>
            Username
            <input className="mq-input" name="username" required autoComplete="off" autoFocus spellCheck={false} />
          </label>
        ) : (
          <p>
            New password for <b>{panel.username}</b>. They are signed out everywhere.
          </p>
        )}
        <label>
          Password
          <input className="mq-input" name="password" type="password" required minLength={10} autoComplete="new-password" autoFocus={panel !== "add"} />
          <small>At least 10 characters.</small>
        </label>
        {panel === "add" && (
          <label>
            Role
            <select className="mq-input" name="role">
              {roles.map((r) => (
                <option key={r}>{r}</option>
              ))}
            </select>
          </label>
        )}
        {failure && (
          <p className="er" role="alert">
            {failure.message}
          </p>
        )}
        <div>
          <button className="mq-btn mq-btn--primary" disabled={create.isPending || update.isPending}>
            {panel === "add" ? "Add user" : "Set password"}
          </button>
        </div>
      </form>
    </Side>
  );

  const actions = (
    <button type="button" className="mq-btn mq-btn--primary" onClick={() => show("add")}>
      <Icon name="ad" />
      Add user
    </button>
  );

  return (
    <Page title="Users" actions={actions} side={side}>
      {users.isError ? (
        <Empty title="Users could not be loaded">
          <p role="alert">{users.error.message}</p>
        </Empty>
      ) : (
        users.data && (
          <>
            {!panel && update.isError && (
              <p className="banner er" role="alert">
                {update.error.message}
              </p>
            )}
            <div className="scroll">
              <table className="mq-table">
                <caption>Users</caption>
                <thead>
                  <tr>
                    <th>Name</th>
                    <th>Role</th>
                    <th>
                      <span className="sr">Actions</span>
                    </th>
                  </tr>
                </thead>
                <tbody>
                  {users.data.map((u) => {
                    const self = u.id === me.id;
                    return (
                      <tr key={u.id}>
                        <td>
                          <b>{u.username}</b> {self && <span className="mu">(you)</span>} {u.disabled && <span className="mq-tag">Disabled</span>}
                        </td>
                        <td>
                          <select
                            className="mq-input"
                            aria-label={`Role of ${u.username}`}
                            value={u.role}
                            disabled={self || update.isPending}
                            title={self ? "You cannot change your own role" : undefined}
                            onChange={(e) => update.mutate({ id: u.id, change: { role: e.target.value as Role } })}
                          >
                            {roles.map((r) => (
                              <option key={r}>{r}</option>
                            ))}
                          </select>
                        </td>
                        <td className="row-actions">
                          <button type="button" className="mq-btn" onClick={() => show(u)}>
                            Set password
                          </button>
                          <button
                            type="button"
                            className="mq-btn"
                            disabled={self || update.isPending}
                            title={self ? "You cannot disable yourself" : u.disabled ? undefined : "Signs them out and blocks sign-in"}
                            onClick={() => update.mutate({ id: u.id, change: { disabled: !u.disabled } })}
                          >
                            {u.disabled ? "Enable" : "Disable"}
                          </button>
                        </td>
                      </tr>
                    );
                  })}
                </tbody>
              </table>
            </div>
          </>
        )
      )}
    </Page>
  );
}
