import { describe, expect, it } from "vitest";
import { act, screen, waitFor } from "@testing-library/react";
import {
  createMemoryHistory,
  createRootRoute,
  createRoute,
  createRouter,
  Outlet,
  RouterProvider,
} from "@tanstack/react-router";
import { Route as pagesFileRoute } from "@/routes/_authed/pages/index";
import { Route as searchFileRoute } from "@/routes/_authed/search";
import { renderWithProviders } from "@/test/providers";

function renderPages(url: string) {
  const root = createRootRoute();
  const authed = createRoute({
    getParentRoute: () => root,
    id: "_authed",
    component: Outlet,
  });
  const pages = pagesFileRoute.update({
    id: "/pages/",
    path: "/pages/",
    getParentRoute: () => authed,
  } as never);
  const previous = createRoute({
    getParentRoute: () => root,
    path: "/previous",
    component: () => <div>Previous page</div>,
  });
  const history = createMemoryHistory({
    initialEntries: ["/previous", url],
    initialIndex: 1,
  });
  const router = createRouter({
    routeTree: root.addChildren([authed.addChildren([pages]), previous]),
    history,
  });
  const filters: (string | undefined)[] = [];
  renderWithProviders(<RouterProvider router={router} />, {
    rpc: {
      pages: {
        listPages: (request) => {
          if (request.state !== undefined) filters.push(request.pageType);
          return { pages: [] };
        },
      },
    },
  });
  return { history, filters };
}

it("ignores an invalid type in a search URL and keeps results", async () => {
  const root = createRootRoute();
  const authed = createRoute({
    getParentRoute: () => root,
    id: "_authed",
    component: Outlet,
  });
  const search = searchFileRoute.update({
    id: "/search",
    path: "/search",
    getParentRoute: () => authed,
  } as never);
  const history = createMemoryHistory({
    initialEntries: ["/search?q=order&pageType=BOGUS"],
  });
  const router = createRouter({
    routeTree: root.addChildren([authed.addChildren([search])]),
    history,
  });
  renderWithProviders(<RouterProvider router={router} />, {
    rpc: {
      pages: {
        listPages: () => ({
          pages: [
            { name: "pages/order", displayName: "Order", pageType: "CLASS" },
          ],
        }),
      },
    },
  });
  expect(
    await screen.findByRole("link", { name: "Order" }),
  ).toBeInTheDocument();
  expect(
    screen.queryByRole("button", { name: "BOGUS" }),
  ).not.toBeInTheDocument();
  expect(history.location.search).not.toContain("pageType");
});

describe("pages route type validation", () => {
  it("replaces an invalid type in the URL without sending it or adding history", async () => {
    const { history, filters } = renderPages(
      "/pages?state=PUBLISHED&pageType=BOGUS&keep=hello",
    );
    expect(await screen.findByText("No pages.")).toBeInTheDocument();
    await waitFor(() =>
      expect(history.location.search).not.toContain("pageType"),
    );
    expect(history.location.search).toContain("state=PUBLISHED");
    expect(history.location.search).toContain("keep=hello");
    expect(filters).toContain(undefined);
    expect(filters).not.toContain("BOGUS");
    expect(
      screen.queryByRole("button", { name: "BOGUS" }),
    ).not.toBeInTheDocument();
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: "All" })).toHaveAttribute(
      "aria-pressed",
      "true",
    );
    act(() => history.back());
    expect(await screen.findByText("Previous page")).toBeInTheDocument();
  });

  it("keeps and sends valid types", async () => {
    const { history, filters } = renderPages(
      "/pages?state=PUBLISHED&pageType=CLASS",
    );
    expect(await screen.findByText("No pages.")).toBeInTheDocument();
    expect(history.location.search).toContain("pageType=CLASS");
    expect(filters).toContain("CLASS");
    expect(screen.getByRole("button", { name: "Class" })).toHaveAttribute(
      "aria-pressed",
      "true",
    );
  });
});
