import { useMutation } from "@tanstack/react-query";
import { Link, Outlet } from "@tanstack/react-router";
import { useEffect, useState, type ReactNode } from "react";
import type { User } from "./api";
import { Icon, type IconName } from "./icons";
import { signOut, useMe } from "./session";
import { SignIn } from "./signin";
import { reset } from "./workspace/store";

const pages: { to: string; label: string; icon: IconName; admin?: boolean }[] = [
  { to: "/workspace", label: "Workspace", icon: "ws" },
  { to: "/flows", label: "Flows", icon: "fl" },
  { to: "/templates", label: "Templates", icon: "te" },
  { to: "/schemas", label: "Schemas", icon: "sc" },
  { to: "/connections", label: "Connections", icon: "co" },
  { to: "/users", label: "Users", icon: "us", admin: true },
  { to: "/audit", label: "Audit", icon: "au", admin: true },
];

/** Everything but the sign-in screen: the navigation and the page of the route. */
export function Shell() {
  const me = useMe();
  // What one person watches must not be on screen for the next.
  const who = me.data?.id;
  useEffect(() => {
    if (who === undefined) reset();
  }, [who]);
  if (me.isPending) return null; // one quick request; a spinner would only flash
  if (me.isError)
    return (
      <Message title="mqdock is not answering">
        <p role="alert">{me.error.message}</p>
        <button className="mq-btn" onClick={() => me.refetch()}>
          Try again
        </button>
      </Message>
    );
  if (!me.data) return <SignIn />;
  return (
    <>
      <Nav user={me.data} />
      <Outlet />
    </>
  );
}

function Nav({ user }: { user: User }) {
  const out = useMutation({ mutationFn: signOut });
  return (
    <nav className="mq-nav" aria-label="Main">
      <div className="mq-logo">mqdock</div>
      {pages
        .filter((p) => !p.admin || user.role === "admin")
        .map((p) => (
          <Link key={p.to} to={p.to}>
            <Icon name={p.icon} />
            {p.label}
          </Link>
        ))}
      <div className="me">
        <span>
          {user.username}
          <small>{user.role}</small>
        </span>
        <span>
          <ThemeButton />
          <IconButton label="Sign out" icon="out" disabled={out.isPending} onClick={() => out.mutate()} />
        </span>
      </div>
      {out.isError && (
        <p className="er" role="alert">
          {out.error.message}
        </p>
      )}
    </nav>
  );
}

function ThemeButton() {
  const [theme, setTheme] = useState(document.documentElement.dataset.theme);
  const other = theme === "dark" ? "light" : "dark";
  const change = () => {
    localStorage.setItem("mqdock-theme", other);
    document.documentElement.dataset.theme = other;
    setTheme(other);
  };
  return <IconButton label={`Use the ${other} theme`} icon={theme === "dark" ? "sun" : "moon"} onClick={change} />;
}

function IconButton({ label, icon, ...button }: { label: string; icon: IconName; disabled?: boolean; onClick: () => void }) {
  return (
    <button type="button" className="mq-btn mq-btn--icon" aria-label={label} title={label} {...button}>
      <Icon name={icon} />
    </button>
  );
}

/** A screen: the title bar and what is under it. */
export function Page({ title, actions, side, children }: { title: string; actions?: ReactNode; side?: ReactNode; children: ReactNode }) {
  useEffect(() => {
    document.title = `${title}, mqdock`;
  }, [title]);
  return (
    <main className="mq-sheet">
      <header className="mq-top">
        <h1>{title}</h1>
        {actions}
      </header>
      <div className="main" style={side ? undefined : { gridColumn: "1 / -1" }}>
        {children}
      </div>
      {side}
    </main>
  );
}

export function Empty({ title, children }: { title: string; children: ReactNode }) {
  return (
    <div className="mq-empty">
      <h2>{title}</h2>
      {children}
    </div>
  );
}

function Message({ title, children }: { title: string; children: ReactNode }) {
  return (
    <main className="mq-signin">
      <Empty title={title}>{children}</Empty>
    </main>
  );
}

/** The server refuses anyway; this says why instead of showing an empty screen. */
export function AdminOnly({ children }: { children: ReactNode }) {
  const me = useMe();
  if (me.data?.role === "admin") return children;
  return (
    <Page title="Admins only">
      <Empty title="You need the admin role">
        <p>Ask an admin to change your role, or go back to the workspace.</p>
        <Link className="mq-btn" to="/workspace">
          Open workspace
        </Link>
      </Empty>
    </Page>
  );
}
