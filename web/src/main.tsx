import { QueryClientProvider } from "@tanstack/react-query";
import { createRootRoute, createRoute, createRouter, Link, redirect, RouterProvider } from "@tanstack/react-router";
import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import "../../design/tokens.css";
import "../../design/app.css";
import "./app.css";
import { queryClient } from "./session";
import { Audit } from "./screens/audit";
import { Connections } from "./screens/connections";
import { FlowPage, Flows } from "./screens/flows";
import { SchemasPage } from "./screens/schemas";
import { Templates } from "./screens/templates";
import { Users } from "./screens/users";
import { Empty, Page, Shell } from "./shell";
import { Workspace } from "./workspace/page";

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
  page("/workspace", Workspace),
  page("/flows", Flows),
  page("/flows/$id", FlowPage),
  page("/templates", Templates),
  page("/schemas", SchemasPage),
  page("/connections", Connections),
  page("/users", Users),
  page("/audit", Audit),
];

const router = createRouter({ routeTree: root.addChildren(routes) });

createRoot(document.getElementById("app")!).render(
  <StrictMode>
    <QueryClientProvider client={queryClient}>
      <RouterProvider router={router} />
    </QueryClientProvider>
  </StrictMode>,
);
