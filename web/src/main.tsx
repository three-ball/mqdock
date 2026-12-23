import { QueryClientProvider } from "@tanstack/react-query";
import { createRootRoute, createRoute, createRouter, Link, redirect, RouterProvider } from "@tanstack/react-router";
import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import "../../design/tokens.css";
import "../../design/app.css";
import "./app.css";
import { queryClient } from "./session";
import { AdminOnly, Empty, Page, Shell } from "./shell";

const root = createRootRoute({
  component: Shell,
  notFoundComponent: () => (
    <Page title="Page not found">
      <Empty title="There is no page at this address">
        <Link className="mq-btn" to="/workspace">
          Open workspace
        </Link>
      </Empty>
    </Page>
  ),
});

const page = (path: string, component: () => React.ReactNode) => createRoute({ getParentRoute: () => root, path, component });

const routes = [
  createRoute({
    getParentRoute: () => root,
    path: "/",
    beforeLoad: () => {
      throw redirect({ to: "/workspace" });
    },
  }),
  page("/workspace", () => (
    <Page title="Workspace">
      <Empty title="The workspace is not built yet">
        <p>Watching sources side by side comes in the next step.</p>
      </Empty>
    </Page>
  )),
  page("/connections", () => (
    <Page title="Connections">
      <Empty title="This screen is not built yet">
        <p>The server already lists connections; the screen comes later.</p>
      </Empty>
    </Page>
  )),
  page("/users", () => (
    <AdminOnly title="Users">
      <Empty title="This screen is not built yet">
        <p>
          Until then, add users with <code>mqdock user create</code>.
        </p>
      </Empty>
    </AdminOnly>
  )),
  page("/audit", () => (
    <AdminOnly title="Audit">
      <Empty title="This screen is not built yet">
        <p>Sign-ins and publishes are already being recorded.</p>
      </Empty>
    </AdminOnly>
  )),
];

const router = createRouter({ routeTree: root.addChildren(routes) });

createRoot(document.getElementById("app")!).render(
  <StrictMode>
    <QueryClientProvider client={queryClient}>
      <RouterProvider router={router} />
    </QueryClientProvider>
  </StrictMode>,
);
