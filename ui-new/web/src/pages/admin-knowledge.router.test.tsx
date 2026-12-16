import { expect, it, vi } from "vitest";
import { screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import {
  createMemoryHistory,
  createRootRoute,
  createRoute,
  createRouter,
  Outlet,
  RouterProvider,
} from "@tanstack/react-router";
import { Route as sourcesFile } from "@/routes/_authed/sources/index";
import { Route as snippetsFile } from "@/routes/_authed/snippets/index";
import { Route as newPageFile } from "@/routes/_authed/pages/new";
import { renderWithProviders } from "@/test/providers";

it("navigates from a source to filtered snippets and the prefilled editor", async () => {
  const root = createRootRoute();
  const authed = createRoute({
    getParentRoute: () => root,
    id: "_authed",
    component: Outlet,
  });
  const sources = sourcesFile.update({
    id: "/sources/",
    path: "/sources/",
    getParentRoute: () => authed,
  } as never);
  const snippets = snippetsFile.update({
    id: "/snippets/",
    path: "/snippets/",
    getParentRoute: () => authed,
  } as never);
  const pageNew = newPageFile.update({
    id: "/pages/new",
    path: "/pages/new",
    getParentRoute: () => authed,
  } as never);
  const history = createMemoryHistory({ initialEntries: ["/sources"] });
  const router = createRouter({
    routeTree: root.addChildren([
      authed.addChildren([sources, snippets, pageNew]),
    ]),
    history,
  });
  const requests: { source?: string; domain?: string; table?: string }[] = [];
  const snippet = {
    name: "snippets/s1",
    displayName: "Travel",
    body: "Content",
    domains: ["domains/finance"],
  };
  renderWithProviders(<RouterProvider router={router} />, {
    rpc: {
      knowledge: {
        listKnowledgeSources: () => ({
          sources: [{ name: "sources/wiki", displayName: "Wiki" }],
        }),
      },
      snippets: {
        listSnippets: (req) => {
          if (req.page?.maxResults !== 1)
            requests.push({
              source: req.filter?.source,
              domain: req.filter?.domain,
              table: req.filter?.table,
            });
          return { snippets: [snippet] };
        },
        getSnippet: () => ({ snippet }),
      },
      domains: {
        listDomains: () => ({
          domains: [{ name: "domains/finance", domainId: "finance" }],
        }),
      },
    },
  });
  await userEvent.click(
    await screen.findByRole("link", { name: "View snippets" }),
  );
  expect(
    await screen.findByRole("button", { name: "Travel" }),
  ).toBeInTheDocument();
  expect(requests).toContainEqual(
    expect.objectContaining({ source: "sources/wiki" }),
  );
  expect(history.location.search).toContain("source=sources%2Fwiki");
  await userEvent.click(screen.getByRole("combobox", { name: "Source" }));
  await userEvent.click(await screen.findByRole("option", { name: "Any" }));
  await userEvent.click(screen.getByRole("combobox", { name: "Source" }));
  await userEvent.click(await screen.findByRole("option", { name: "Wiki" }));
  await userEvent.click(screen.getByRole("combobox", { name: "Domain" }));
  await userEvent.click(await screen.findByRole("option", { name: "finance" }));
  await userEvent.type(
    screen.getByPlaceholderText("catalog.schema.table"),
    "main.finance.trips",
  );
  await userEvent.click(screen.getByRole("button", { name: "Apply filters" }));
  await waitFor(() =>
    expect(requests).toContainEqual({
      source: "sources/wiki",
      domain: "domains/finance",
      table: "main.finance.trips",
    }),
  );
  expect(history.location.search).toContain("domain=domains%2Ffinance");
  await userEvent.click(screen.getByRole("button", { name: "Travel" }));
  await userEvent.click(
    await screen.findByRole("link", { name: "Promote to draft page" }),
  );
  expect(await screen.findByLabelText("Name")).toHaveValue("Travel");
  await waitFor(() =>
    expect(history.location.search).toContain("fromSnippet=s1"),
  );
});

it("denies a non-admin opening a snippet promotion URL", async () => {
  const { Code, ConnectError } = await import("@connectrpc/connect");
  const root = createRootRoute();
  const authed = createRoute({
    getParentRoute: () => root,
    id: "_authed",
    component: Outlet,
  });
  const pageNew = newPageFile.update({
    id: "/pages/new",
    path: "/pages/new",
    getParentRoute: () => authed,
  } as never);
  const router = createRouter({
    routeTree: root.addChildren([authed.addChildren([pageNew])]),
    history: createMemoryHistory({
      initialEntries: ["/pages/new?fromSnippet=s1"],
    }),
  });
  const getSnippet = vi.fn(() => ({}));
  renderWithProviders(<RouterProvider router={router} />, {
    rpc: {
      snippets: {
        listSnippets: () => {
          throw new ConnectError("Denied", Code.PermissionDenied);
        },
        getSnippet,
      },
    },
  });
  expect(
    await screen.findByText("Only metastore admins can view snippets"),
  ).toBeInTheDocument();
  expect(getSnippet).not.toHaveBeenCalled();
});
