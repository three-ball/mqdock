export type Role = "viewer" | "editor" | "admin";
export type User = { id: number; username: string; role: Role; disabled: boolean };

export class ApiError extends Error {
  constructor(
    readonly status: number,
    message: string,
  ) {
    super(message);
  }
}

// The server's messages are lower-case fragments; make a sentence of one.
const sentence = (s: string) => s.charAt(0).toUpperCase() + s.slice(1) + (/[.!?]$/.test(s) ? "" : ".");

export async function api<T = void>(method: string, path: string, body?: unknown): Promise<T> {
  let res: Response;
  try {
    res = await fetch(path, {
      method,
      // The header is what the server asks of every request that changes something.
      headers: { "X-MQDOCK-CSRF": "1", ...(body !== undefined && { "Content-Type": "application/json" }) },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
  } catch {
    throw new ApiError(0, "Cannot reach the server. Check that mqdock is running, then try again.");
  }
  if (!res.ok) {
    const answer = await res.json().catch(() => null);
    throw new ApiError(res.status, sentence(answer?.error ?? `the server answered ${res.status}`));
  }
  return (res.status === 204 ? undefined : await res.json()) as T;
}
