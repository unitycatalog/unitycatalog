import { describe, expect, it, vi } from "vitest";
import {
  act,
  fireEvent,
  screen,
  waitFor,
  within,
} from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import {
  createBrowserHistory,
  createMemoryHistory,
  createRootRoute,
  createRoute,
  createRouter,
  RouterProvider,
} from "@tanstack/react-router";
import { renderWithProviders } from "@/test/providers";
import DomainGraph from "@/pages/DomainGraph";
import { Route as graphFileRoute } from "@/routes/_authed/domains/$domain_.graph";

function renderGraphRouter(
  history = createMemoryHistory({ initialEntries: ["/domains/finance/graph"] }),
  typed = false,
) {
  const root = createRootRoute();
  const graphRoute = createRoute({
    getParentRoute: () => root,
    path: "/domains/$domain/graph",
    validateSearch: graphFileRoute.options.validateSearch,
    component: () => {
      const { domain } = graphRoute.useParams();
      const { node } = graphRoute.useSearch();
      return <DomainGraph domainId={domain} node={node} />;
    },
  });
  const pageRoute = createRoute({
    getParentRoute: () => root,
    path: "/pages/$page",
    component: () => <div>Relationship detail</div>,
  });
  const router = createRouter({
    routeTree: root.addChildren([graphRoute, pageRoute]),
    history,
  });
  const result = renderWithProviders(<RouterProvider router={router} />, {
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
      pages: {
        listPages: () => ({
          pages: typed
            ? [
                {
                  name: "pages/customer",
                  displayName: "Customer",
                  pageType: "CLASS",
                },
                {
                  name: "pages/order",
                  displayName: "Order",
                  pageType: "CLASS",
                },
                {
                  name: "pages/buys",
                  displayName: "Buys",
                  pageType: "RELATIONSHIP",
                  origin: "pages/customer",
                  destination: "pages/order",
                },
              ]
            : [{ name: "pages/s1", displayName: "Orders" }],
        }),
        listPageAssetLinks: () => ({ assetLinks: [] }),
        getPage: () => ({
          page: {
            name: "pages/customer",
            displayName: "Customer",
            pageType: "CLASS",
          },
        }),
      },
    },
  });
  const view = () =>
    result.container
      .querySelector('[data-testid="graph-viewport"]')!
      .getAttribute("transform");
  return { ...result, router, view };
}

async function openPage() {
  await userEvent.click(
    await screen.findByRole("button", { name: "Page Orders" }),
  );
  await userEvent.click(
    within(await screen.findByTestId("selection-card")).getByRole("link", {
      name: "Open",
    }),
  );
  expect(await screen.findByText("Relationship detail")).toBeInTheDocument();
}

// happy-dom keeps history state by reference; browsers serialize it.
function cloneBrowserState() {
  const getState = Object.getOwnPropertyDescriptor(
    window.History.prototype,
    "state",
  )!.get!;
  const state = vi
    .spyOn(window.history, "state", "get")
    .mockImplementation(() => structuredClone(getState.call(window.history)));
  const nativePush = window.History.prototype.pushState;
  const nativeReplace = window.History.prototype.replaceState;
  const pushes = vi
    .spyOn(window.History.prototype, "pushState")
    .mockImplementation(function (this: History, data, unused, url) {
      return nativePush.call(this, structuredClone(data), unused, url);
    });
  const writes = vi
    .spyOn(window.History.prototype, "replaceState")
    .mockImplementation(function (this: History, data, unused, url) {
      return nativeReplace.call(this, structuredClone(data), unused, url);
    });
  return {
    writes,
    restore: () => {
      delete (window.history as unknown as { pushState?: unknown }).pushState;
      delete (window.history as unknown as { replaceState?: unknown })
        .replaceState;
      pushes.mockRestore();
      writes.mockRestore();
      state.mockRestore();
    },
  };
}

describe("domain graph router history", () => {
  it("debounces browser history writes without notifying the router", async () => {
    window.history.replaceState({}, "", "/domains/finance/graph");
    const history = createBrowserHistory();
    const writes = vi.spyOn(window.History.prototype, "replaceState");
    try {
      const { router, view, unmount } = renderGraphRouter(history);
      await screen.findByRole("button", { name: "Page Orders" });
      const loads = vi.spyOn(router, "load");
      writes.mockClear();
      for (let i = 0; i < 10; i++)
        fireEvent.click(
          screen.getByRole("button", { name: i % 2 ? "Zoom out" : "Zoom in" }),
        );
      expect(writes.mock.calls.length).toBe(0);
      await act(() => new Promise((resolve) => setTimeout(resolve, 400)));
      expect(writes.mock.calls.length).toBe(1);
      expect(loads).not.toHaveBeenCalled();
      expect(
        JSON.parse(window.history.state.domainGraphView).graphKey.length,
      ).toBeLessThan(40);
      fireEvent.click(screen.getByRole("button", { name: "Zoom in" }));
      const latest = view();
      unmount();
      expect(writes.mock.calls.length).toBe(2);
      const saved = JSON.parse(window.history.state.domainGraphView);
      expect(
        `translate(${saved.view.x} ${saved.view.y}) scale(${saved.view.scale})`,
      ).toBe(latest);
      expect(loads).not.toHaveBeenCalled();
    } finally {
      writes.mockRestore();
      history.destroy();
    }
  });

  it("keeps navigation usable if a native history save is rejected", async () => {
    window.history.replaceState({}, "", "/domains/finance/graph");
    const history = createBrowserHistory();
    const writes = vi
      .spyOn(window.History.prototype, "replaceState")
      .mockImplementationOnce(() => {
        throw new DOMException("History rate limit", "SecurityError");
      });
    try {
      renderGraphRouter(history);
      await screen.findByRole("button", { name: "Page Orders" });
      fireEvent.click(screen.getByRole("button", { name: "Zoom in" }));
      await act(() => new Promise((resolve) => setTimeout(resolve, 400)));
      expect(writes).toHaveBeenCalled();
      await openPage();
      expect(window.location.pathname).toBe("/pages/s1");
    } finally {
      writes.mockRestore();
      history.destroy();
    }
  });

  it("coalesces rapid zoom writes, avoids router loads, and flushes the latest view on unmount", async () => {
    const { router, view, unmount } = renderGraphRouter();
    await screen.findByRole("button", { name: "Page Orders" });
    const replaces = vi.spyOn(router.history, "replace");
    const loads = vi.spyOn(router, "load");
    for (let i = 0; i < 10; i++)
      fireEvent.click(
        screen.getByRole("button", { name: i % 2 ? "Zoom out" : "Zoom in" }),
      );
    expect(replaces.mock.calls.length).toBeLessThanOrEqual(1);
    expect(loads).not.toHaveBeenCalled();
    await act(() => new Promise((resolve) => setTimeout(resolve, 400)));
    expect(replaces.mock.calls.length).toBeLessThanOrEqual(2);
    const state = router.history.location.state as { domainGraphView?: string };
    const snapshot = JSON.parse(state.domainGraphView!);
    expect(snapshot.graphKey.length).toBeLessThan(40);
    expect(state.domainGraphView).not.toContain("snippets/s1");
    expect(state.domainGraphView).not.toContain('"nodes"');
    fireEvent.click(screen.getByRole("button", { name: "Zoom in" }));
    const latest = view();
    unmount();
    const saved = JSON.parse(
      (router.history.location.state as { domainGraphView: string })
        .domainGraphView,
    );
    expect(
      `translate(${saved.view.x} ${saved.view.y}) scale(${saved.view.scale})`,
    ).toBe(latest);
  });
  it("keeps a pending zoom through immediate browser Back then Forward", async () => {
    window.history.replaceState({}, "", "/pages/s1");
    const { writes, restore } = cloneBrowserState();
    const history = createBrowserHistory();
    try {
      const { router, view, unmount } = renderGraphRouter(history);
      await screen.findByText("Relationship detail");
      await act(async () => {
        await router.navigate({
          to: "/domains/$domain/graph",
          params: { domain: "finance" },
        });
      });
      await screen.findByRole("button", { name: "Page Orders" });
      writes.mockClear();
      const initial = view();
      fireEvent.click(screen.getByRole("button", { name: "Zoom in" }));
      const zoomed = view();
      expect(zoomed).not.toBe(initial);
      expect(writes).not.toHaveBeenCalled();
      act(() => history.back());
      await screen.findByText("Relationship detail");
      act(() => history.forward());
      await screen.findByRole("button", { name: "Page Orders" });
      await waitFor(() => expect(view()).toBe(zoomed));
      await waitFor(() => {
        const persisted = JSON.parse(window.history.state.domainGraphView);
        expect(
          `translate(${persisted.view.x} ${persisted.view.y}) scale(${persisted.view.scale})`,
        ).toBe(zoomed);
      });
      unmount();
      const remounted = renderGraphRouter(history);
      await screen.findByRole("button", { name: "Page Orders" });
      await waitFor(() => expect(remounted.view()).toBe(zoomed));
    } finally {
      history.destroy();
      restore();
    }
  });

  it("keeps a pending browser zoom when selection and Open navigate immediately", async () => {
    window.history.replaceState({}, "", "/domains/finance/graph");
    const { restore } = cloneBrowserState();
    const history = createBrowserHistory();
    try {
      const { router, view } = renderGraphRouter(history);
      const node = await screen.findByRole("button", {
        name: "Page Orders",
      });
      fireEvent.click(screen.getByRole("button", { name: "Zoom in" }));
      const zoomed = view();
      fireEvent.click(node);
      await waitFor(() =>
        expect(router.state.location.search).toEqual({ node: "page:s1" }),
      );
      await userEvent.click(
        within(screen.getByTestId("selection-card")).getByRole("link", {
          name: "Open",
        }),
      );
      await screen.findByText("Relationship detail");
      act(() => history.back());
      await screen.findByTestId("selection-card");
      await waitFor(() => expect(view()).toBe(zoomed));
    } finally {
      history.destroy();
      restore();
    }
  });

  it("flushes a pending zoom before selection changes the search entry", async () => {
    const { router, view } = renderGraphRouter();
    const node = await screen.findByRole("button", { name: "Page Orders" });
    fireEvent.click(screen.getByRole("button", { name: "Zoom in" }));
    const zoomed = view();
    fireEvent.click(node);
    await waitFor(() =>
      expect(router.state.location.search).toEqual({ node: "page:s1" }),
    );
    await userEvent.click(
      within(screen.getByTestId("selection-card")).getByRole("link", {
        name: "Open",
      }),
    );
    await screen.findByText("Relationship detail");
    act(() => router.history.back());
    await screen.findByTestId("selection-card");
    await waitFor(() => expect(view()).toBe(zoomed));
  });

  it("round trips the selected node and view through a detail page and Back", async () => {
    sessionStorage.clear();
    const { router, view } = renderGraphRouter();
    await userEvent.click(
      await screen.findByRole("button", { name: "Page Orders" }),
    );
    await waitFor(() =>
      expect(router.state.location.search).toEqual({ node: "page:s1" }),
    );
    await userEvent.click(screen.getByRole("button", { name: "Zoom in" }));
    const before = view();
    await userEvent.click(
      within(screen.getByTestId("selection-card")).getByRole("link", {
        name: "Open",
      }),
    );
    expect(await screen.findByText("Relationship detail")).toBeInTheDocument();
    act(() => router.history.back());
    expect(await screen.findByTestId("selection-card")).toHaveTextContent(
      "Orders",
    );
    await waitFor(() => expect(view()).toBe(before));
    expect(router.state.location.search).toEqual({ node: "page:s1" });
  });

  it("fits a fresh navigation to the same graph instead of restoring another entry", async () => {
    sessionStorage.clear();
    const { router, view } = renderGraphRouter();
    await screen.findByRole("button", { name: "Page Orders" });
    const fit = view();
    await userEvent.click(screen.getByRole("button", { name: "Zoom in" }));
    expect(view()).not.toBe(fit);
    await openPage();
    await act(async () => {
      await router.navigate({
        to: "/domains/$domain/graph",
        params: { domain: "finance" },
      });
    });
    await screen.findByRole("button", { name: "Page Orders" });
    await waitFor(() => expect(view()).toBe(fit));
  });

  it("fits on Back if the canvas size changed while away", async () => {
    sessionStorage.clear();
    let width = 1000;
    const original = HTMLElement.prototype.getBoundingClientRect;
    const rect = vi
      .spyOn(HTMLElement.prototype, "getBoundingClientRect")
      .mockImplementation(function (this: HTMLElement) {
        if (this.dataset.testid === "graph-canvas")
          return { width, height: 620 } as DOMRect;
        return original.call(this);
      });
    try {
      const { router, view } = renderGraphRouter();
      await screen.findByRole("button", { name: "Page Orders" });
      await userEvent.click(screen.getByRole("button", { name: "Zoom in" }));
      const zoomed = view();
      await openPage();
      width = 800;
      await act(async () => {
        await router.navigate({
          to: "/domains/$domain/graph",
          params: { domain: "finance" },
        });
      });
      await screen.findByRole("button", { name: "Page Orders" });
      const freshFit = view();
      expect(freshFit).not.toBe(zoomed);
      act(() => router.history.back());
      await screen.findByText("Relationship detail");
      act(() => router.history.back());
      await screen.findByTestId("selection-card");
      await waitFor(() => expect(view()).toBe(freshFit));
    } finally {
      rect.mockRestore();
    }
  });
});

describe("typed relationship navigation", () => {
  it("opens a relationship with Enter and restores class selection and zoom on Back", async () => {
    const { router, view } = renderGraphRouter(undefined, true);
    const customer = await screen.findByRole("button", {
      name: "Class Customer",
    });
    fireEvent.click(customer);
    await waitFor(() =>
      expect(router.state.location.search).toEqual({ node: "page:customer" }),
    );
    fireEvent.click(screen.getByRole("button", { name: "Zoom in" }));
    const before = view();
    const link = within(
      await screen.findByRole("region", { name: "Relationships" }),
    ).getByRole("link", { name: /Buys/ });
    link.focus();
    await userEvent.keyboard("{Enter}");
    expect(await screen.findByText("Relationship detail")).toBeInTheDocument();
    expect(router.state.location.pathname).toBe("/pages/buys");
    act(() => router.history.back());
    expect(await screen.findByTestId("selection-card")).toHaveTextContent(
      "Customer",
    );
    await waitFor(() => expect(view()).toBe(before));
    expect(router.state.location.search).toEqual({ node: "page:customer" });
  });
});

it("opens a drawn relationship edge without clearing selection and preserves modified-click behavior", async () => {
  const { router, view, container } = renderGraphRouter(undefined, true);
  await userEvent.click(
    await screen.findByRole("button", { name: "Class Customer" }),
  );
  await waitFor(() =>
    expect(router.state.location.search).toEqual({ node: "page:customer" }),
  );
  fireEvent.click(screen.getByRole("button", { name: "Zoom in" }));
  const before = view();
  const path = container.querySelector('[data-relationship="pages/buys"]')!;
  expect(path.closest("a")).toHaveAttribute("href", "/pages/buys");
  fireEvent.click(path, { ctrlKey: true });
  expect(router.state.location.pathname).toBe("/domains/finance/graph");
  expect(router.state.location.search).toEqual({ node: "page:customer" });
  await userEvent.click(path);
  expect(await screen.findByText("Relationship detail")).toBeInTheDocument();
  act(() => router.history.back());
  expect(await screen.findByTestId("selection-card")).toHaveTextContent(
    "Customer",
  );
  await waitFor(() => expect(view()).toBe(before));
  expect(router.state.location.search).toEqual({ node: "page:customer" });
});
