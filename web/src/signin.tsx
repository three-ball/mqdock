import { useMutation } from "@tanstack/react-query";
import { useEffect, useRef, type FormEvent } from "react";
import { signIn } from "./session";

export function SignIn() {
  const login = useMutation({
    mutationFn: (form: { username: string; password: string }) => signIn(form.username, form.password),
  });
  const password = useRef<HTMLInputElement>(null);
  useEffect(() => {
    document.title = "Sign in, mqdock";
  }, []);
  // After a failure, typing the password again is the next thing to do.
  useEffect(() => {
    if (login.isError) password.current?.select();
  }, [login.isError, login.submittedAt]);

  const submit = (e: FormEvent<HTMLFormElement>) => {
    e.preventDefault();
    const data = new FormData(e.currentTarget);
    login.mutate({ username: String(data.get("username")), password: String(data.get("password")) });
  };

  return (
    <main className="mq-signin">
      <form className="mq-form" onSubmit={submit}>
        <div>
          <h1 className="mq-logo">mqdock</h1>
          <p className="mu">One place for MQTT and Kafka messages</p>
        </div>
        {login.isError && (
          <p className="er" role="alert" id="signin-error">
            {login.error.message}
          </p>
        )}
        <label>
          Username
          <input className="mq-input" name="username" required autoFocus autoComplete="username" autoCapitalize="none" spellCheck={false} />
        </label>
        <label>
          Password
          <input
            ref={password}
            className="mq-input"
            name="password"
            type="password"
            required
            autoComplete="current-password"
            aria-describedby={login.isError ? "signin-error" : undefined}
          />
        </label>
        <button className="mq-btn mq-btn--primary" disabled={login.isPending}>
          {login.isPending ? "Signing in" : "Sign in"}
        </button>
      </form>
    </main>
  );
}
