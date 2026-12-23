// How an audit entry reads. No React here, so that it can be tested.
export type Entry = {
  id: number;
  at: string;
  username: string;
  action: string;
  target: string;
  detail?: Record<string, unknown>;
};

export const actions: Record<string, string> = {
  "auth.login": "Signed in",
  "auth.login_failed": "Sign-in failed",
  "auth.logout": "Signed out",
  "user.create": "Added user",
  "user.update": "Changed user",
  "connection.test": "Tested connection",
  publish: "Published",
  "publish.denied": "Publish blocked",
  "publish.failed": "Publish failed",
};

export const refused = (action: string) => /denied|failed/.test(action);

/** Everything in the detail but the size, which has a column of its own. */
export function describe(detail: Entry["detail"] = {}): string {
  return Object.entries(detail)
    .filter(([name]) => name !== "size")
    .map(([name, value]) => {
      if (name === "sha256") return `sha256 ${String(value).slice(0, 8)}…`;
      if (name === "reason" || name === "error") return String(value);
      if (name === "ok") return value ? "passed" : "failed";
      if (name === "disabled") return value ? "disabled" : "enabled";
      if (name === "retain") return "retained";
      return `${name} ${String(value)}`;
    })
    .join(", ");
}

export const periods = { today: "Today", week: "Last 7 days", month: "Last 30 days", all: "All time" };
export type Period = keyof typeof periods;

/** The start of a period as the API takes it; "Today" is from midnight here. */
export function since(period: Period, now = new Date()): string | null {
  if (period === "all") return null;
  if (period === "today") return new Date(now.getFullYear(), now.getMonth(), now.getDate()).toISOString();
  return new Date(now.getTime() - (period === "week" ? 7 : 30) * 24 * 3600 * 1000).toISOString();
}
