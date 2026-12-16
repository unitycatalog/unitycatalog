import { describe, expect, it, vi } from "vitest";
import { act, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import {
  createMemoryHistory,
  createRootRoute,
  createRoute,
  createRouter,
  Outlet,
  RouterProvider,
} from "@tanstack/react-router";
import { Route as domainFileRoute } from "@/routes/_authed/domains/$domain";
import { renderWithProviders } from "@/test/providers";

function renderDomain(initial = "/domains/finance") {
  const root = createRootRoute();
  const authed = createRoute({
    getParentRoute: () => root,
    id: "_authed",
    component: Outlet,
  });
  const domain = domainFileRoute.update({
    id: "/domains/$domain",
    path: "/domains/$domain",
    getParentRoute: () => authed,
  } as never);
  const page = createRoute({
    getParentRoute: () => authed,
    path: "/pages/$page",
    component: () => <div>Page detail</div>,
  });
  const previous = createRoute({
    getParentRoute: () => root,
    path: "/previous",
    component: () => <div>Previous page</div>,
  });
  const history = createMemoryHistory({
    initialEntries: ["/previous", initial],
    initialIndex: 1,
  });
  const router = createRouter({
    routeTree: root.addChildren([authed.addChildren([domain, page]), previous]),
    history,
  });
  const pageRequests: (string | undefined)[] = [];
  renderWithProviders(<RouterProvider router={router} />, {
    rpc: {
      domains: {
        getDomain: () => ({
          domain: {
            name: "domains/finance",
            domainId: "finance",
            tagKey: "area",
          },
        }),
        listDomainAssets: () => ({ assets: [] }),
      },
      snippets: { listSnippets: () => ({ snippets: [] }) },
      knowledge: { listKnowledgeSources: () => ({ sources: [] }) },
      pages: {
        listPages: (request) => {
          if (request.domain) pageRequests.push(request.pageType);
          return {
            pages: [
              {
                name: "pages/customer",
                domain: "domains/finance",
                displayName: "Customer",
                pageType: "CLASS",
              },
            ],
          };
        },
      },
    },
  });
  return { router, history, pageRequests };
}

describe("domain route history", () => {
  it("restores the Pages tab and type after opening a page and Back", async () => {
    const { history, pageRequests } = renderDomain();
    await userEvent.click(
      await screen.findByRole("tab", { name: "Pages (1)" }),
    );
    await waitFor(() => expect(history.location.search).toContain("tab=pages"));
    await userEvent.click(
      within(screen.getByRole("group", { name: "Type" })).getByRole("button", {
        name: "Class",
      }),
    );
    await waitFor(() =>
      expect(history.location.search).toContain("pageType=CLASS"),
    );
    await waitFor(() => expect(pageRequests).toContain("CLASS"));
    await userEvent.click(
      await screen.findByRole("link", { name: "Customer" }),
    );
    expect(await screen.findByText("Page detail")).toBeInTheDocument();
    act(() => history.back());
    expect(
      await screen.findByRole("tab", { name: "Pages (1)", selected: true }),
    ).toBeInTheDocument();
    expect(
      within(screen.getByRole("group", { name: "Type" })).getByRole("button", {
        name: "Class",
      }),
    ).toHaveAttribute("aria-pressed", "true");
    expect(history.location.search).toContain("tab=pages");
    expect(history.location.search).toContain("pageType=CLASS");
  });

  it("restores a valid tab and filter directly from the URL", async () => {
    const { pageRequests } = renderDomain(
      "/domains/finance?tab=pages&pageType=CLASS",
    );
    expect(
      await screen.findByRole("tab", { name: "Pages (1)", selected: true }),
    ).toBeInTheDocument();
    expect(
      within(screen.getByRole("group", { name: "Type" })).getByRole("button", {
        name: "Class",
      }),
    ).toHaveAttribute("aria-pressed", "true");
    await waitFor(() => expect(pageRequests).toContain("CLASS"));
  });

  it.each([
    ["tab=BOGUS&pageType=BOGUS", "", ""],
    ["tab=BOGUS&pageType=CLASS", "", "CLASS"],
    ["tab=pages&pageType=BOGUS", "pages", ""],
    ["tab=&pageType=42", "", ""],
  ])(
    "replaces invalid domain params (%s) without changing other history",
    async (query, tab, pageType) => {
      const { history, pageRequests } = renderDomain(
        `/domains/finance?${query}&keep=hello`,
      );
      await screen.findByRole("tab", { name: /Assets/ });
      await waitFor(() => {
        const params = new URLSearchParams(history.location.search);
        expect(params.get("tab") ?? "").toBe(tab);
        expect(params.get("pageType") ?? "").toBe(pageType);
        expect(params.get("keep")).toBe("hello");
      });
      expect(pageRequests).not.toContain("BOGUS");
      act(() => history.back());
      expect(await screen.findByText("Previous page")).toBeInTheDocument();
    },
  );

  it("replaces invalid params on subsequent navigation", async () => {
    const { history } = renderDomain();
    await screen.findByRole("tab", { name: /Assets/ });
    const replaces = vi.spyOn(history, "replace");
    act(() =>
      history.push("/domains/finance?tab=BOGUS&pageType=BOGUS&keep=hello"),
    );
    await waitFor(() => expect(replaces).toHaveBeenCalled());
    await waitFor(() => expect(history.location.search).toBe("?keep=hello"));
    act(() => history.back());
    await waitFor(() => expect(history.location.href).toBe("/domains/finance"));
  });

  it("ignores invalid tab and page type values", async () => {
    const { pageRequests } = renderDomain(
      "/domains/finance?tab=BOGUS&pageType=BOGUS",
    );
    expect(
      await screen.findByRole("tab", { name: "Assets (0)", selected: true }),
    ).toBeInTheDocument();
    expect(pageRequests).not.toContain("BOGUS");
  });
});
