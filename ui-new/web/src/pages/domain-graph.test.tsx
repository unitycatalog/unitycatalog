import { useState } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import {
  act,
  fireEvent,
  screen,
  waitFor,
  within,
} from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { Code, ConnectError } from "@connectrpc/connect";

vi.mock("@tanstack/react-router", () => import("@/test/tanstack-router-mock"));

import {
  renderHookWithProviders,
  renderWithProviders,
  type RpcHandlers,
} from "@/test/providers";
import DomainGraph, { DEFAULT_VIEWPORT, typeFills } from "@/pages/DomainGraph";
import {
  useCreatePageAssetLink,
  useListAllPageAssetLinks,
} from "@/hooks/pages";
import { CONTROLS_RESERVE, fitLabel, LEGEND_RESERVE } from "@/lib/domainGraph";
import * as graphLib from "@/lib/domainGraph";
import { navigateMock, routerMock } from "@/test/tanstack-router-mock";

beforeEach(() => {
  sessionStorage.clear();
  routerMock.history.location.state = {};
  navigateMock.mockClear();
});

// The fixture domain: 3 tables and 2 pages.
const financeRpc: RpcHandlers = {
  domains: {
    getDomain: () => ({
      domain: {
        name: "domains/finance",
        domainId: "finance",
        tagKey: "area",
        description: "Finance area of the sample catalog",
      },
    }),
    listDomainAssets: () => ({
      assets: [
        {
          securableType: "table",
          fullName: "acme.sales.customers",
        },
        {
          securableType: "table",
          fullName: "acme.sales.orders",
        },
        {
          securableType: "table",
          fullName: "acme.sales.refunds",
        },
      ],
    }),
  },
  pages: {
    listPages: () => ({
      pages: [
        { name: "pages/p1", displayName: "Revenue policy" },
        { name: "pages/p2", displayName: "Travel policy" },
      ],
    }),
    listPageAssetLinks: (request) => ({
      assetLinks:
        request.pageId === "p1" && request.category === "RELATED_ASSETS"
          ? [
              {
                name: "pages/p1/links/1",
                assetType: "ASSET_TYPE_UC_TABLE",
                assetId: "acme.sales.orders",
              },
            ]
          : request.pageId === "p2" && request.category === "SOURCE"
            ? [
                {
                  name: "pages/p2/links/1",
                  assetType: "ASSET_TYPE_ACCOUNT_PAGE",
                  assetId: "p1",
                },
                {
                  name: "pages/p2/links/2",
                  assetType: "ASSET_TYPE_EXTERNAL_URL",
                  assetId: "https://example.com/policy",
                },
              ]
            : [],
    }),
    getPage: () => ({
      page: {
        name: "pages/p1",
        displayName: "Revenue policy",
        description: "Quarterly revenue rules for the sales schema.",
      },
    }),
  },
};

const typedRpc: RpcHandlers = {
  ...financeRpc,
  pages: {
    listPages: () => ({
      pages: [
        {
          name: "pages/customer",
          displayName: "Customer",
          pageType: "CLASS",
          domain: "domains/finance",
        },
        {
          name: "pages/order",
          displayName: "Order",
          pageType: "CLASS",
          domain: "domains/finance",
        },
        ...[
          ["buys", "Buys", "customer", "order"],
          ["returns", "Returns", "customer", "order"],
          ["buyer", "Has buyer", "order", "customer"],
          ["refers", "Refers", "customer", "customer"],
        ].map(([id, displayName, origin, destination]) => ({
          name: `pages/${id}`,
          displayName,
          pageType: "RELATIONSHIP",
          origin: `pages/${origin}`,
          destination: `pages/${destination}`,
          cardinality: "MANY_TO_ONE",
          domain: "domains/finance",
        })),
        {
          name: "pages/unavailable",
          displayName: "Unavailable endpoint",
          pageType: "RELATIONSHIP",
          origin: "pages/customer",
          destination: "pages/hidden",
          domain: "domains/finance",
        },
      ],
    }),
    listPageAssetLinks: () => ({ assetLinks: [] }),
    getPage: (request) => ({
      page: {
        name: `pages/${request.pageId}`,
        displayName: "Customer",
        pageType: "CLASS",
      },
    }),
  },
};

const renderGraph = (rpc: RpcHandlers = financeRpc) =>
  renderWithProviders(<DomainGraph domainId="finance" />, { rpc });

const canvasEl = (container: HTMLElement) =>
  container.querySelector('[data-testid="graph-canvas"]') as HTMLDivElement;

const renderLargeGraph = () => {
  const pages = Array.from({ length: 60 }, (_, i) => ({
    name: `pages/p${i}`,
    displayName: `Policy ${i}`,
  }));
  return renderGraph({
    ...financeRpc,
    pages: {
      listPages: () => ({ pages }),
      listPageAssetLinks: () => ({ assetLinks: [] }),
    },
  });
};

describe("typed graph structure", () => {
  it.each([
    ["programmatic", 1104, 814, 692],
    ["keyboard", 1104, 814, 692],
    ["mouse", 1104, 814, 692],
    ["programmatic", 944, 654, 512],
    ["keyboard", 944, 654, 512],
    ["mouse", 944, 654, 512],
  ] as const)(
    "refits the untouched typed graph on dock via %s activation at %i px",
    async (activation, wide, narrow, height) => {
      const fit = vi.spyOn(graphLib, "fitGraphView");
      try {
        const { container } = renderGraph(typedRpc);
        const customer = await screen.findByRole("button", {
          name: "Class Customer",
        });
        const canvas = canvasEl(container);
        const viewport = container.querySelector(
          '[data-testid="graph-viewport"]',
        )!;
        vi.spyOn(canvas, "getBoundingClientRect").mockImplementation(
          () =>
            ({
              width: screen.queryByTestId("selection-card") ? narrow : wide,
              height,
            }) as DOMRect,
        );
        fireEvent(window, new Event("resize"));
        const original = viewport.getAttribute("transform")!;
        if (activation === "keyboard") {
          customer.focus();
          fireEvent.keyDown(customer, { key: "Enter" });
        } else if (activation === "mouse") await userEvent.click(customer);
        else fireEvent.click(customer);
        await waitFor(() =>
          expect(fit.mock.calls.some((call) => call[1].width === narrow)).toBe(
            true,
          ),
        );
        const i = fit.mock.calls.findLastIndex(
          (call) => call[1].width === narrow,
        );
        const layout = fit.mock.calls[i][0];
        const expected = fit.mock.results[i].value;
        for (const id of ["page:customer", "page:order"]) {
          const label = container.querySelector(
            `[data-label-for="${id}"] text`,
          );
          expect(label).toHaveAttribute("text-anchor", "start");
          expect(Number(label!.getAttribute("x"))).toBeGreaterThan(0);
        }
        expect(viewport.getAttribute("transform")).toBe(
          `translate(${expected.x} ${expected.y}) scale(${expected.scale})`,
        );
        expect(expected.scale).toBeLessThanOrEqual(
          Number(original.match(/scale\(([^)]+)\)/)![1]),
        );
        expect(
          expected.x + layout.bounds.minX * expected.scale,
        ).toBeGreaterThanOrEqual(0);
        expect(
          expected.x + layout.bounds.maxX * expected.scale,
        ).toBeLessThanOrEqual(narrow);
        expect(
          expected.y + layout.bounds.minY * expected.scale,
        ).toBeGreaterThanOrEqual(0);
        expect(
          expected.y + layout.bounds.maxY * expected.scale,
        ).toBeLessThanOrEqual(height);
      } finally {
        fit.mockRestore();
      }
    },
  );

  it.each(["programmatic", "keyboard", "mouse"] as const)(
    "preserves a manually panned typed view on %s dock activation",
    async (activation) => {
      const { container } = renderGraph(typedRpc);
      const customer = await screen.findByRole("button", {
        name: "Class Customer",
      });
      const canvas = canvasEl(container);
      const viewport = container.querySelector(
        '[data-testid="graph-viewport"]',
      )!;
      vi.spyOn(canvas, "getBoundingClientRect").mockImplementation(
        () =>
          ({
            width: screen.queryByTestId("selection-card") ? 814 : 1104,
            height: 692,
          }) as DOMRect,
      );
      fireEvent(window, new Event("resize"));
      fireEvent.keyDown(canvas, { key: "ArrowRight" });
      const parse = () =>
        viewport
          .getAttribute("transform")!
          .match(/translate\(([^ ]+) ([^)]+)\) scale\(([^)]+)\)/)!
          .slice(1)
          .map(Number);
      const [x, y, scale] = parse();
      if (activation === "keyboard") {
        customer.focus();
        fireEvent.keyDown(customer, { key: "Enter" });
      } else if (activation === "mouse") await userEvent.click(customer);
      else fireEvent.click(customer);
      await waitFor(() => expect(parse()[0]).not.toBe(x));
      const [nextX, nextY, nextScale] = parse();
      expect(nextScale).toBeCloseTo(scale);
      expect((407 - nextX) / scale).toBeCloseTo((552 - x) / scale);
      expect((346 - nextY) / scale).toBeCloseTo((346 - y) / scale);
    },
  );

  it("shows a safe notice for an unavailable class-link target", async () => {
    renderGraph({
      ...financeRpc,
      pages: {
        listPages: () => ({
          pages: [
            { name: "pages/class", displayName: "Class", pageType: "CLASS" },
          ],
        }),
        listPageAssetLinks: (request) => ({
          assetLinks:
            request.category === "CHILD_OF"
              ? [{ assetType: "ASSET_TYPE_ACCOUNT_PAGE", assetId: "hidden" }]
              : [],
        }),
      },
    });
    expect(
      await screen.findByText(/1 item cannot be drawn/),
    ).toBeInTheDocument();
    expect(screen.queryByText("hidden")).not.toBeInTheDocument();
  });

  it("draws separate curved mapping and untyped paths without adding an arrow to the untyped link", async () => {
    const { container } = renderGraph({
      ...financeRpc,
      pages: {
        listPages: () => ({
          pages: [
            { name: "pages/class", displayName: "Class", pageType: "CLASS" },
          ],
        }),
        listPageAssetLinks: (request) => ({
          assetLinks: ["SOURCE", "DATA_MAPPING"].includes(request.category)
            ? [
                {
                  assetType: "ASSET_TYPE_UC_TABLE",
                  assetId: "acme.sales.orders",
                },
              ]
            : [],
        }),
      },
    });
    await screen.findByRole("button", { name: "Class Class" });
    const mapping = container.querySelector('path[data-edge-type="mapping"]')!;
    const untypedPath = container.querySelector(
      'path[data-edge-type="asset-link"]',
    )!;
    expect(untypedPath.getAttribute("d")).not.toBe(mapping.getAttribute("d"));
    expect(mapping).toHaveAttribute("marker-end");
    expect(untypedPath).not.toHaveAttribute("marker-end");
  });

  it("shows type counts and reachable, styled typed edges", async () => {
    const rpc: RpcHandlers = {
      ...financeRpc,
      pages: {
        listPages: () => ({
          pages: [
            { name: "pages/child", displayName: "Child", pageType: "CLASS" },
            { name: "pages/parent", displayName: "Parent", pageType: "CLASS" },
            {
              name: "pages/property",
              displayName: "Code",
              pageType: "PROPERTY",
              appliesTo: "pages/child",
            },
            {
              name: "pages/default",
              displayName: "Notes",
              pageType: "DEFAULT",
            },
            {
              name: "pages/unavailable",
              displayName: "Missing",
              pageType: "PROPERTY",
            },
            {
              name: "pages/relation",
              displayName: "Link",
              pageType: "RELATIONSHIP",
              origin: "pages/child",
              destination: "pages/parent",
            },
          ],
        }),
        listPageAssetLinks: (request) => ({
          assetLinks:
            request.pageId === "child" && request.category === "CHILD_OF"
              ? [{ assetType: "ASSET_TYPE_ACCOUNT_PAGE", assetId: "parent" }]
              : request.pageId === "child" &&
                  request.category === "DATA_MAPPING"
                ? [
                    {
                      assetType: "ASSET_TYPE_UC_TABLE",
                      assetId: "shop.sales.orders",
                    },
                    {
                      assetType: "ASSET_TYPE_UC_TABLE",
                      assetId: "shop.sales.calculations",
                    },
                  ]
                : request.pageId === "relation" && request.category === "SOURCE"
                  ? [
                      {
                        assetType: "ASSET_TYPE_UC_TABLE",
                        assetId: "acme.sales.orders",
                      },
                    ]
                  : [],
        }),
      },
    };
    const { container } = renderGraph(rpc);
    const legend = await screen.findByTestId("graph-legend");
    expect(
      screen.getByRole("button", { name: "Class Child" }),
    ).toBeInTheDocument();
    expect(
      screen.getByRole("button", { name: "Property Code" }),
    ).toBeInTheDocument();
    expect(
      screen.getByRole("button", { name: "Relationship Link" }),
    ).toBeInTheDocument();
    expect(
      screen.getByRole("button", { name: "Page Notes" }),
    ).toBeInTheDocument();
    expect(within(legend).getByText("Tables (5)")).toBeInTheDocument();
    expect(within(legend).getByText("Classes (2)")).toBeInTheDocument();
    expect(within(legend).getByText("Properties (2)")).toBeInTheDocument();
    expect(within(legend).getByText("Pages (1)")).toBeInTheDocument();
    expect(within(legend).getByText("Relationships (1)")).toBeInTheDocument();
    for (const [id, shape] of [
      ["child", "class"],
      ["property", "property"],
      ["relation", "relationship"],
      ["default", "page"],
    ]) {
      expect(
        container.querySelector(
          `[data-node-id="page:${id}"] [data-page-shape="${shape}"]`,
        ),
      ).toBeInTheDocument();
      expect(
        legend.querySelector(`[data-legend-shape="${shape}"]`),
      ).toBeInTheDocument();
    }
    expect(
      container.querySelector(
        '[data-node-id="page:child"] [data-page-shape="class"] > circle[fill="none"]',
      ),
    ).toBeInTheDocument();
    expect(
      container.querySelector(
        '[data-node-id="page:property"] polygon[data-page-shape="property"]',
      ),
    ).toHaveAttribute("opacity", "0.75");
    expect(
      container.querySelector(
        '[data-node-id="page:relation"] rect[data-page-shape="relationship"]',
      ),
    ).toHaveAttribute("rx");
    expect(
      container.querySelector(
        '[data-node-id="page:default"] circle[data-page-shape="page"]',
      ),
    ).toBeInTheDocument();
    expect(
      legend.querySelectorAll(`li > span.${typeFills.page.bg}`).length,
    ).toBe(1);
    const swatches = [...legend.querySelectorAll("li > span:first-child")];
    const palette = Object.values(typeFills);
    const hues = swatches
      .map(
        (swatch) =>
          palette.find((entry) => swatch.classList.contains(entry.bg))!.hue,
      )
      .filter((hue): hue is number => hue !== null);
    for (let i = 0; i < hues.length; i++)
      for (let j = i + 1; j < hues.length; j++)
        expect(
          Math.min(
            Math.abs(hues[i] - hues[j]),
            360 - Math.abs(hues[i] - hues[j]),
          ),
        ).toBeGreaterThanOrEqual(25);
    expect(
      legend.querySelector('[data-legend-shape="property"] polygon'),
    ).toBeInTheDocument();
    expect(
      legend.querySelector('[data-legend-shape="relationship"] rect'),
    ).toBeInTheDocument();
    for (const id of ["child", "property", "relation"]) {
      const button = container.querySelector(
        `[data-node-id="page:${id}"] [role="button"]`,
      ) as SVGElement;
      button.focus();
      expect(button).toHaveFocus();
      expect(button.querySelector("[data-focus-ring]")).toHaveClass(
        "group-focus-visible:stroke-foreground",
      );
    }
    const classEdge = container.querySelector('[data-edge-type="class-link"]');
    expect(classEdge).toHaveAttribute("stroke-dasharray", "4 3");
    expect(
      container.querySelector('[data-edge-type="property"]'),
    ).not.toHaveAttribute("stroke-dasharray");
    expect(
      container.querySelector('[data-edge-type="mapping"]'),
    ).not.toHaveAttribute("stroke-dasharray");
    expect(
      screen.getByRole("link", { name: /child.*subclass of.*parent/i }),
    ).toHaveAttribute("href", "/pages/parent");
    expect(
      screen.getByRole("link", { name: /child.*maps to.*shop.sales.orders/i }),
    ).toHaveAttribute("href", "/catalog/shop/sales/member/orders");
    expect(screen.getByText(/1 .*cannot be drawn/i)).toBeInTheDocument();
    expect(
      screen.getByRole("link", {
        name: /child.*maps to.*shop.sales.calculations/i,
      }),
    ).toHaveAttribute("href", "/catalog/shop/sales/member/calculations");
    fireEvent.keyDown(screen.getByRole("button", { name: "Class Child" }), {
      key: "Enter",
    });
    expect(screen.getByTestId("selection-card")).toHaveTextContent("Child");
    const tableButton = screen.getByRole("button", {
      name: "Table shop.sales.calculations",
    });
    expect(tableButton.querySelector("title")).toHaveTextContent(
      "shop.sales.calculations",
    );
    expect(
      container.querySelector(
        '[data-label-for="table:shop.sales.calculations"] [data-graph-label]',
      ),
    ).toHaveTextContent(/^calculations$/);
    fireEvent.click(
      screen.getByRole("button", { name: "Table shop.sales.calculations" }),
    );
    expect(screen.getByTestId("selection-card")).toHaveTextContent(
      "shop.sales.calculations",
    );
    expect(
      within(screen.getByTestId("selection-card")).getByRole("link", {
        name: "Open",
      }),
    ).toHaveAttribute("href", "/catalog/shop/sales/member/calculations");
  });
});

describe("the domain graph view", () => {
  it("removes an unknown node search even when the graph is empty", async () => {
    renderWithProviders(
      <DomainGraph domainId="finance" node="page:missing" />,
      {
        rpc: {
          domains: {
            getDomain: financeRpc.domains?.getDomain,
            listDomainAssets: () => ({ assets: [] }),
          },
          snippets: { listSnippets: () => ({ snippets: [] }) },
          pages: { listPages: () => ({ pages: [] }) },
        },
      },
    );
    await screen.findByText("No tables or knowledge in this domain yet.");
    expect(navigateMock).toHaveBeenCalledWith(
      expect.objectContaining({ search: { node: undefined }, replace: true }),
    );
  });

  it("ignores and removes an unknown node search without dimming the graph", async () => {
    const { container } = renderWithProviders(
      <DomainGraph domainId="finance" node="page:missing" />,
      { rpc: financeRpc },
    );
    await screen.findByRole("button", { name: "Page Travel policy" });
    expect(screen.queryByTestId("selection-card")).not.toBeInTheDocument();
    expect(
      container.querySelectorAll('[data-graph-node][opacity="0.25"]'),
    ).toHaveLength(0);
    expect(container.querySelectorAll('line[opacity="0.15"]')).toHaveLength(0);
    expect(navigateMock).toHaveBeenCalledWith(
      expect.objectContaining({ search: { node: undefined }, replace: true }),
    );
  });

  it("restores the selected node from search and writes changes to search", async () => {
    renderWithProviders(<DomainGraph domainId="finance" node="page:p2" />, {
      rpc: financeRpc,
    });
    const panel = await screen.findByTestId("selection-card");
    expect(within(panel).getByText("Travel policy")).toBeInTheDocument();
    await userEvent.click(
      screen.getByRole("button", { name: "Table acme.sales.orders" }),
    );
    expect(navigateMock).toHaveBeenLastCalledWith(
      expect.objectContaining({ search: { node: "table:acme.sales.orders" } }),
    );
    await userEvent.click(
      within(screen.getByTestId("selection-card")).getByRole("button", {
        name: "Close selection",
      }),
    );
    expect(navigateMock).toHaveBeenLastCalledWith(
      expect.objectContaining({ search: { node: undefined } }),
    );
  });

  it("restores pan and zoom from the same history entry", async () => {
    const first = renderGraph();
    await screen.findByRole("button", { name: "Page Travel policy" });
    const viewport = first.container.querySelector(
      '[data-testid="graph-viewport"]',
    )!;
    await userEvent.click(screen.getByRole("button", { name: "Zoom in" }));
    const zoomed = viewport.getAttribute("transform");
    first.unmount();
    const second = renderGraph();
    await screen.findByRole("button", { name: "Page Travel policy" });
    const restored = second.container.querySelector(
      '[data-testid="graph-viewport"]',
    )!;
    expect(restored.getAttribute("transform")).toBe(zoomed);
    const saved = JSON.parse(
      routerMock.history.location.state.domainGraphView as string,
    );
    expect(saved.isAutoFit).toBe(false);
    const scale = Number(zoomed!.match(/scale\(([^)]+)\)/)![1]);
    vi.spyOn(
      canvasEl(second.container),
      "getBoundingClientRect",
    ).mockReturnValue({ width: 350, height: 420 } as DOMRect);
    fireEvent(window, new Event("resize"));
    expect(
      Number(restored.getAttribute("transform")!.match(/scale\(([^)]+)\)/)![1]),
    ).toBe(scale);
  });

  it("continues auto-fitting after restoring an untouched history entry", async () => {
    const first = renderGraph();
    await screen.findByRole("button", { name: "Page Travel policy" });
    first.unmount();
    expect(routerMock.history.location.state.domainGraphView).toBeTypeOf(
      "string",
    );
    const saved = JSON.parse(
      routerMock.history.location.state.domainGraphView as string,
    );
    expect(saved.isAutoFit).toBe(true);
    const second = renderGraph();
    await screen.findByRole("button", { name: "Page Travel policy" });
    const viewport = second.container.querySelector(
      '[data-testid="graph-viewport"]',
    )!;
    const scale = () =>
      Number(viewport.getAttribute("transform")!.match(/scale\(([^)]+)\)/)![1]);
    const wideFit = scale();
    vi.spyOn(
      canvasEl(second.container),
      "getBoundingClientRect",
    ).mockReturnValue({ width: 350, height: 420 } as DOMRect);
    fireEvent(window, new Event("resize"));
    expect(scale()).toBeLessThan(wideFit);
  });

  it("restores the view after returning with a toggled legend", async () => {
    const pages = Array.from({ length: 41 }, (_, i) => ({
      name: `pages/p${i}`,
      displayName: `Page ${i}`,
    }));
    const rpc: RpcHandlers = {
      ...financeRpc,
      pages: {
        listPages: () => ({ pages }),
        listPageAssetLinks: () => ({ assetLinks: [] }),
      },
    };
    const first = renderGraph(rpc);
    await screen.findByRole("button", { name: "Page Page 40" });
    await userEvent.click(screen.getByRole("button", { name: "Legend" }));
    await userEvent.click(screen.getByRole("button", { name: "Zoom in" }));
    const zoomed = first.container
      .querySelector('[data-testid="graph-viewport"]')!
      .getAttribute("transform");
    first.unmount();
    const second = renderGraph(rpc);
    await screen.findByRole("button", { name: "Page Page 40" });
    expect(screen.getByRole("button", { name: "Legend" })).toHaveAttribute(
      "aria-expanded",
      "true",
    );
    expect(
      second.container
        .querySelector('[data-testid="graph-viewport"]')!
        .getAttribute("transform"),
    ).toBe(zoomed);
  });

  it("falls back to fit when saved graph content has changed", async () => {
    const first = renderGraph();
    await screen.findByRole("button", { name: "Page Travel policy" });
    const initial = first.container
      .querySelector('[data-testid="graph-viewport"]')!
      .getAttribute("transform");
    await userEvent.click(screen.getByRole("button", { name: "Zoom in" }));
    first.unmount();
    const saved = JSON.parse(
      routerMock.history.location.state.domainGraphView as string,
    );
    saved.graphKey = "old graph";
    routerMock.history.location.state.domainGraphView = JSON.stringify(saved);
    const second = renderGraph();
    await screen.findByRole("button", { name: "Page Travel policy" });
    expect(
      second.container
        .querySelector('[data-testid="graph-viewport"]')!
        .getAttribute("transform"),
    ).toBe(initial);
  });

  it("falls back to fit if a saved pan puts the entire graph offscreen", async () => {
    const first = renderGraph();
    await screen.findByRole("button", { name: "Page Travel policy" });
    const initial = first.container
      .querySelector('[data-testid="graph-viewport"]')!
      .getAttribute("transform");
    first.unmount();
    const saved = JSON.parse(
      routerMock.history.location.state.domainGraphView as string,
    );
    saved.view.x = -100000;
    routerMock.history.location.state.domainGraphView = JSON.stringify(saved);
    const second = renderGraph();
    await screen.findByRole("button", { name: "Page Travel policy" });
    expect(
      second.container
        .querySelector('[data-testid="graph-viewport"]')!
        .getAttribute("transform"),
    ).toBe(initial);
  });

  it("opens at the whole-graph fit and has a single fit control", async () => {
    const pages = Array.from({ length: 60 }, (_, i) => ({
      name: `pages/p${i}`,
      displayName: `Page ${i}`,
    }));
    const { container } = renderGraph({
      ...financeRpc,
      pages: {
        listPages: () => ({ pages }),
        listPageAssetLinks: () => ({ assetLinks: [] }),
      },
    });
    await screen.findByRole("button", { name: "Page Page 59" });
    const viewport = container.querySelector('[data-testid="graph-viewport"]')!;
    const initial = viewport.getAttribute("transform");
    expect(
      screen.queryByRole("button", { name: "Reset view" }),
    ).not.toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Zoom in" }));
    await userEvent.click(
      screen.getByRole("button", { name: "Fit whole graph" }),
    );
    expect(viewport.getAttribute("transform")).toBe(initial);
  });

  it("keeps auto-fit when a node click has two pixels of pointer jitter", async () => {
    const { container } = renderLargeGraph();
    const node = await screen.findByRole("button", {
      name: "Table acme.sales.customers",
    });
    await screen.findByRole("button", { name: "Page Policy 59" });
    const canvas = canvasEl(container);
    const viewport = container.querySelector('[data-testid="graph-viewport"]')!;
    const scale = () =>
      Number(viewport.getAttribute("transform")!.match(/scale\(([^)]+)\)/)![1]);
    const before = scale();
    fireEvent.pointerDown(node, {
      clientX: 100,
      clientY: 100,
      pointerId: 1,
      isPrimary: true,
    });
    fireEvent.pointerMove(node, {
      clientX: 102,
      clientY: 100,
      pointerId: 1,
      isPrimary: true,
    });
    fireEvent.pointerUp(node, {
      clientX: 102,
      clientY: 100,
      pointerId: 1,
      isPrimary: true,
    });
    fireEvent.click(node);
    expect(screen.getByTestId("selection-card")).toBeInTheDocument();
    vi.spyOn(canvas, "getBoundingClientRect").mockReturnValue({
      width: 600,
      height: 420,
    } as DOMRect);
    fireEvent(window, new Event("resize"));
    const dockedFit = viewport.getAttribute("transform");
    expect(scale()).toBeLessThan(before);
    await userEvent.click(
      screen.getByRole("button", { name: "Fit whole graph" }),
    );
    expect(viewport.getAttribute("transform")).toBe(dockedFit);
  });

  it("does not pan on a sub-threshold canvas move and still refits when selecting", async () => {
    const { container } = renderLargeGraph();
    const node = await screen.findByRole("button", {
      name: "Table acme.sales.customers",
    });
    await screen.findByRole("button", { name: "Page Policy 59" });
    const canvas = canvasEl(container);
    const viewport = container.querySelector('[data-testid="graph-viewport"]')!;
    const initial = viewport.getAttribute("transform");
    fireEvent.pointerDown(canvas, {
      clientX: 100,
      clientY: 100,
      pointerId: 1,
      isPrimary: true,
    });
    fireEvent.pointerMove(canvas, {
      clientX: 102,
      clientY: 100,
      pointerId: 1,
      isPrimary: true,
    });
    fireEvent.pointerUp(canvas, {
      clientX: 102,
      clientY: 100,
      pointerId: 1,
      isPrimary: true,
    });
    expect(viewport.getAttribute("transform")).toBe(initial);
    fireEvent.click(node);
    expect(screen.getByTestId("selection-card")).toBeInTheDocument();
    vi.spyOn(canvas, "getBoundingClientRect").mockReturnValue({
      width: 600,
      height: 420,
    } as DOMRect);
    fireEvent(window, new Event("resize"));
    const dockedFit = viewport.getAttribute("transform");
    await userEvent.click(
      screen.getByRole("button", { name: "Fit whole graph" }),
    );
    expect(viewport.getAttribute("transform")).toBe(dockedFit);
  });

  it("keeps a view manual after dragging beyond the threshold", async () => {
    const { container } = renderLargeGraph();
    await screen.findByRole("button", { name: "Page Policy 59" });
    const canvas = canvasEl(container);
    const viewport = container.querySelector('[data-testid="graph-viewport"]')!;
    const scale = () =>
      Number(viewport.getAttribute("transform")!.match(/scale\(([^)]+)\)/)![1]);
    const before = viewport.getAttribute("transform");
    const originalScale = scale();
    fireEvent.pointerDown(canvas, {
      clientX: 100,
      clientY: 100,
      pointerId: 1,
      isPrimary: true,
    });
    fireEvent.pointerMove(canvas, {
      clientX: 104,
      clientY: 100,
      pointerId: 1,
      isPrimary: true,
    });
    fireEvent.pointerUp(canvas, {
      clientX: 104,
      clientY: 100,
      pointerId: 1,
      isPrimary: true,
    });
    expect(viewport.getAttribute("transform")).not.toBe(before);
    vi.spyOn(canvas, "getBoundingClientRect").mockReturnValue({
      width: 600,
      height: 420,
    } as DOMRect);
    fireEvent(window, new Event("resize"));
    expect(scale()).toBe(originalScale);
    await userEvent.click(
      screen.getByRole("button", { name: "Fit whole graph" }),
    );
    expect(scale()).toBeLessThan(originalScale);
  });

  it("refits untouched views on resize and retains manual zoom until Fit", async () => {
    const pages = Array.from({ length: 60 }, (_, i) => ({
      name: `pages/p${i}`,
      displayName: `Policy ${i}`,
    }));
    const { container } = renderGraph({
      ...financeRpc,
      pages: {
        listPages: () => ({ pages }),
        listPageAssetLinks: () => ({ assetLinks: [] }),
      },
    });
    await screen.findByRole("button", { name: "Page Policy 59" });
    const canvas = canvasEl(container);
    const viewport = container.querySelector('[data-testid="graph-viewport"]')!;
    const scale = () =>
      Number(viewport.getAttribute("transform")!.match(/scale\(([^)]+)\)/)![1]);
    const rect = vi
      .spyOn(canvas, "getBoundingClientRect")
      .mockReturnValue({ width: 600, height: 420 } as DOMRect);
    fireEvent(window, new Event("resize"));
    const narrowFit = scale();
    await userEvent.click(screen.getByRole("button", { name: "Legend" }));
    expect(scale()).toBeLessThan(narrowFit);
    await userEvent.click(screen.getByRole("button", { name: "Legend" }));
    expect(scale()).toBeCloseTo(narrowFit);
    rect.mockReturnValue({ width: 1000, height: 620 } as DOMRect);
    fireEvent(window, new Event("resize"));
    const wideFit = scale();
    expect(wideFit).toBeGreaterThan(narrowFit);
    await userEvent.click(screen.getByRole("button", { name: "Zoom in" }));
    const manual = scale();
    rect.mockReturnValue({ width: 600, height: 420 } as DOMRect);
    fireEvent(window, new Event("resize"));
    expect(scale()).toBe(manual);
    await userEvent.click(
      screen.getByRole("button", { name: "Fit whole graph" }),
    );
    expect(scale()).toBeCloseTo(narrowFit);
    rect.mockReturnValue({ width: 1000, height: 620 } as DOMRect);
    fireEvent(window, new Event("resize"));
    expect(scale()).toBeCloseTo(wideFit);
  });

  it("treats keyboard panning as manual until keyboard reset", async () => {
    const pages = Array.from({ length: 60 }, (_, i) => ({
      name: `pages/p${i}`,
      displayName: `Policy ${i}`,
    }));
    const { container } = renderGraph({
      ...financeRpc,
      pages: {
        listPages: () => ({ pages }),
        listPageAssetLinks: () => ({ assetLinks: [] }),
      },
    });
    await screen.findByRole("button", { name: "Page Policy 59" });
    const canvas = canvasEl(container);
    const viewport = container.querySelector('[data-testid="graph-viewport"]')!;
    const scale = () =>
      Number(viewport.getAttribute("transform")!.match(/scale\(([^)]+)\)/)![1]);
    const wide = scale();
    fireEvent.keyDown(canvas, { key: "ArrowRight" });
    const rect = vi
      .spyOn(canvas, "getBoundingClientRect")
      .mockReturnValue({ width: 600, height: 420 } as DOMRect);
    fireEvent(window, new Event("resize"));
    expect(scale()).toBe(wide);
    fireEvent.keyDown(canvas, { key: "0" });
    const narrow = scale();
    expect(narrow).toBeLessThan(wide);
    rect.mockReturnValue({ width: 1000, height: 620 } as DOMRect);
    fireEvent(window, new Event("resize"));
    expect(scale()).toBeCloseTo(wide);
  });

  it("preserves the user's zoom and centre across canvas resizing and legend toggle", async () => {
    const { container } = renderGraph();
    await screen.findByRole("button", { name: "Page Travel policy" });
    await userEvent.click(screen.getByRole("button", { name: "Zoom in" }));
    const canvas = canvasEl(container);
    const viewport = container.querySelector('[data-testid="graph-viewport"]')!;
    const readView = () => {
      const [, x, y, scale] = viewport
        .getAttribute("transform")!
        .match(/translate\((-?[\d.]+) (-?[\d.]+)\) scale\(([\d.]+)\)/)!;
      return { x: Number(x), y: Number(y), scale: Number(scale) };
    };
    const before = readView();
    const rect = vi
      .spyOn(canvas, "getBoundingClientRect")
      .mockReturnValue({ width: 712, height: 620 } as DOMRect);
    fireEvent(window, new Event("resize"));
    expect(readView().x).toBeCloseTo(before.x - 144);
    expect(readView().y).toBeCloseTo(before.y);
    expect(readView().scale).toBe(before.scale);
    const afterResize = viewport.getAttribute("transform");
    await userEvent.click(screen.getByRole("button", { name: "Legend" }));
    expect(viewport.getAttribute("transform")).toBe(afterResize);
    rect.mockReturnValue({ width: 1000, height: 620 } as DOMRect);
    fireEvent(window, new Event("resize"));
    expect(readView().x).toBeCloseTo(before.x);
    expect(readView().scale).toBe(before.scale);
  });

  it("renders the label and leader layer after every node circle", async () => {
    const { container } = renderGraph();
    await screen.findByRole("button", { name: "Page Travel policy" });
    const nodes = container.querySelector('[data-testid="graph-nodes"]')!;
    const labels = container.querySelector('[data-testid="graph-labels"]')!;
    expect(nodes.querySelectorAll('circle[role="button"]').length).toBe(6);
    expect(
      labels.querySelectorAll("[data-graph-label]").length,
    ).toBeGreaterThan(0);
    expect(nodes.nextElementSibling).toBe(labels);
  });

  it("connects displaced labels to their nodes", async () => {
    const pages = Array.from({ length: 60 }, (_, i) => ({
      name: `pages/p${i}`,
      displayName: `Finance page ${i} reference`,
    }));
    const { container } = renderGraph({
      ...financeRpc,
      pages: {
        listPages: () => ({ pages }),
        listPageAssetLinks: () => ({ assetLinks: [] }),
      },
    });
    await screen.findByRole("button", {
      name: "Page Finance page 59 reference",
    });
    const leaders = container.querySelectorAll("[data-graph-leader]");
    expect(leaders.length).toBeGreaterThan(0);
    for (const leader of leaders)
      expect(
        leader.parentElement?.querySelector("[data-graph-label]"),
      ).toBeInTheDocument();
  });

  it("renders node leaders from the label edge to the circle edge", async () => {
    const spy = vi.spyOn(graphLib, "nodeLabelLeader");
    try {
      const pages = Array.from({ length: 60 }, (_, i) => ({
        name: `pages/p${i}`,
        displayName: `Finance page ${i} reference`,
      }));
      const { container } = renderGraph({
        ...financeRpc,
        pages: {
          listPages: () => ({ pages }),
          listPageAssetLinks: () => ({ assetLinks: [] }),
        },
      });
      await screen.findByRole("button", {
        name: "Page Finance page 59 reference",
      });
      const path = container.querySelector("[data-graph-leader]")!;
      expect(path).toBeInTheDocument();
      const id = path.parentElement?.getAttribute("data-label-for");
      const call = spy.mock.calls
        .map((args, i) => ({ args, value: spy.mock.results[i].value }))
        .filter(({ args, value }) => args[0].id === id && value)
        .at(-1)!;
      expect(call).toBeDefined();
      const [node] = call.args,
        leader = call.value!;
      expect(path).toHaveAttribute(
        "d",
        `M ${leader.endX - node.x} ${leader.endY - node.y} L ${leader.x - node.x} ${leader.y - node.y}`,
      );
    } finally {
      spy.mockRestore();
    }
  });

  it("renders a leader for a ten-pixel node-label gap", async () => {
    const spy = vi
      .spyOn(graphLib, "cullGraphLabels")
      .mockImplementation((layout, _edges, view) => {
        const node = layout.nodes.find((item) => item.type === "domain");
        if (!node) return [];
        const x = node.x * view.scale + view.x,
          y = node.y * view.scale + view.y;
        const box = {
          minX: x + node.r * view.scale + 10,
          maxX: x + node.r * view.scale + 70,
          minY: y - 8,
          maxY: y + 8,
        };
        return [
          {
            id: node.id,
            text: node.name,
            box,
            x: (box.minX - view.x) / view.scale,
            y: node.y,
            anchor: "start",
            baseline: "central",
          },
        ];
      });
    try {
      const { container } = renderGraph();
      await screen.findByRole("button", { name: "Domain finance" });
      const path = container.querySelector("[data-graph-leader]");
      expect(path).toBeInTheDocument();
      const [layout, , view] = spy.mock.calls.at(-1)!;
      const node = layout.nodes.find((item) => item.type === "domain")!;
      const values = path!
        .getAttribute("d")!
        .match(/-?\d+(?:\.\d+)?(?:e[+-]?\d+)?/gi)!
        .map(Number);
      expect(values).toHaveLength(4);
      expect(values[0]).toBeCloseTo(node.r + 10 / view.scale, 6);
      expect(values[1]).toBeCloseTo(0, 6);
      expect(values[2]).toBeCloseTo(node.r, 6);
      expect(values[3]).toBeCloseTo(0, 6);
    } finally {
      spy.mockRestore();
    }
  });

  it("renders visible labels at a constant screen size when zooming", async () => {
    const { container } = renderGraph();
    await screen.findByRole("button", { name: "Domain finance" });
    const viewport = container.querySelector('[data-testid="graph-viewport"]')!;
    const label = () => container.querySelector("[data-graph-label]")!;
    const scale = () =>
      Number(viewport.getAttribute("transform")!.match(/scale\(([^)]+)\)/)![1]);
    expect(Number(label().getAttribute("font-size")) * scale()).toBeCloseTo(12);
    expect(label()).toHaveAttribute("paint-order", "stroke");
    expect(label()).toHaveClass("stroke-card");
    await userEvent.click(screen.getByRole("button", { name: "Zoom in" }));
    expect(Number(label().getAttribute("font-size")) * scale()).toBeCloseTo(12);
  });

  it("docks selection outside the canvas and offers a close button", async () => {
    const { container } = renderGraph();
    await userEvent.click(
      await screen.findByRole("button", { name: "Table acme.sales.orders" }),
    );
    const canvas = canvasEl(container);
    const panel = await screen.findByTestId("selection-card");
    expect(canvas.contains(panel)).toBe(false);
    expect(panel.parentElement).toBe(canvas.parentElement);
    await userEvent.click(
      within(panel).getByRole("button", { name: "Close selection" }),
    );
    expect(screen.queryByTestId("selection-card")).not.toBeInTheDocument();
  });

  it.each([
    [36, "true"],
    [37, "false"],
  ] as const)(
    "uses the 40-node legend boundary with %i pages",
    async (count, expanded) => {
      const pages = Array.from({ length: Number(count) }, (_, i) => ({
        name: `pages/p${i}`,
        displayName: `Page ${i}`,
      }));
      renderGraph({
        ...financeRpc,
        pages: {
          listPages: () => ({ pages }),
          listPageAssetLinks: () => ({ assetLinks: [] }),
        },
      });
      await screen.findByRole("button", {
        name: `Page Page ${Number(count) - 1}`,
      });
      expect(screen.getByRole("button", { name: "Legend" })).toHaveAttribute(
        "aria-expanded",
        expanded,
      );
    },
  );

  it("opens the large-graph legend collapsed and toggles it", async () => {
    const fit = vi.spyOn(graphLib, "fitGraphView");
    const pages = Array.from({ length: 41 }, (_, i) => ({
      name: `pages/p${i}`,
      displayName: `Page ${i}`,
    }));
    renderGraph({
      ...financeRpc,
      pages: {
        listPages: () => ({ pages }),
        listPageAssetLinks: () => ({ assetLinks: [] }),
      },
    });
    await screen.findByRole("button", { name: "Page Page 40" });
    const toggle = screen.getByRole("button", { name: "Legend" });
    expect(toggle).toHaveAttribute("aria-expanded", "false");
    expect(fit.mock.calls.at(-1)?.[2]).toEqual({ width: 0, height: 0 });
    await userEvent.click(toggle);
    expect(toggle).toHaveAttribute("aria-expanded", "true");
    expect(screen.getByText("Pages (41)")).toBeInTheDocument();
    expect(fit.mock.calls.at(-1)?.[2]).toEqual(LEGEND_RESERVE);
    fit.mockRestore();
  });
  it("renders one focusable node per domain entity, named by its display name", async () => {
    const { container } = renderGraph();
    for (const name of [
      "Domain finance",
      "Table acme.sales.customers",
      "Table acme.sales.orders",
      "Table acme.sales.refunds",
      "Page Revenue policy",
      "Page Travel policy",
    ]) {
      expect(await screen.findByRole("button", { name })).toBeInTheDocument();
    }
    // Six graph nodes; the zoom buttons are plain buttons without the role.
    const nodes = container.querySelectorAll('[role="button"]');
    expect(nodes).toHaveLength(6);
    for (const node of nodes) {
      expect(node).toHaveAttribute("tabindex", "0");
    }
  });

  it("uses the foreground token for the focused node ring", async () => {
    renderGraph();
    const node = await screen.findByRole("button", {
      name: "Table acme.sales.orders",
    });
    node.focus();
    expect(node.className).toContain("focus-visible:stroke-foreground");
    expect(node.className).toContain("stroke-2");
    expect(node).toHaveAttribute("vector-effect", "non-scaling-stroke");
  });

  it("shows the full display name on hover rather than the resource id", async () => {
    const { container } = renderGraph();
    const node = await screen.findByRole("button", {
      name: "Page Travel policy",
    });
    // This name fits the new budget and the title retains it in full.
    expect(node.querySelector("title")).toHaveTextContent("Travel policy");
    const label = container.querySelector(
      '[data-label-for="page:p2"] [data-graph-label]',
    ) as SVGTextElement;
    expect(label).toHaveTextContent(fitLabel("Travel policy"));
    expect(label.textContent).toBe("Travel policy");
  });

  it("ends the breadcrumb trail in Graph between the domain and the leaf", async () => {
    renderGraph();
    const breadcrumb = await screen.findByRole("navigation", {
      name: "breadcrumb",
    });
    expect(
      within(breadcrumb).getByRole("link", { name: "Domains" }),
    ).toHaveAttribute("href", "/domains");
    expect(
      within(breadcrumb).getByRole("link", { name: "finance" }),
    ).toHaveAttribute("href", "/domains/finance");
    expect(within(breadcrumb).getByText("Graph")).toHaveAttribute(
      "aria-current",
      "page",
    );
  });

  it("shows the legend count for every type present", async () => {
    renderGraph();
    const legend = await screen.findByText("Legend");
    for (const entry of ["Domains (1)", "Tables (3)", "Pages (2)"]) {
      expect(
        within(legend.closest("div") as HTMLElement).getByText(entry),
      ).toBeInTheDocument();
    }
  });

  it("gives every legend entry its own clearly distinct hue", async () => {
    const { container } = renderGraph();
    await screen.findByText("Legend");
    const legend = container.querySelector(
      '[data-testid="graph-legend"]',
    ) as HTMLElement;
    const swatches = Array.from(
      legend.querySelectorAll("li > span:first-child"),
    );
    expect(swatches.length).toBeGreaterThan(1);
    const hueOf = (swatch: Element) => {
      const bg = swatch.className.split(" ").find((c) => c.startsWith("bg-"));
      const palette = {
        ...typeFills,
      };
      const entry = Object.values(palette).find((color) => color.bg === bg);
      expect(entry).toBeDefined();
      return entry!.hue;
    };
    const hues = swatches.map(hueOf);
    for (let i = 0; i < hues.length; i++) {
      for (let j = i + 1; j < hues.length; j++) {
        const a = hues[i];
        const b = hues[j];
        if (a === null || b === null) continue;
        const distance = Math.min(Math.abs(a - b), 360 - Math.abs(a - b));
        expect(distance).toBeGreaterThanOrEqual(25);
      }
    }
  });

  it("selects a table node on click, dims unrelated nodes and edges, and links to the table", async () => {
    const { container } = renderGraph();
    await userEvent.click(
      await screen.findByRole("button", { name: "Table acme.sales.customers" }),
    );

    const card = await screen.findByTestId("selection-card");
    expect(within(card).getByText("acme.sales.customers")).toBeInTheDocument();
    expect(within(card).getByText("Table")).toBeInTheDocument();
    // customers has one direct membership edge.
    expect(within(card).getByText("Membership").nextSibling).toHaveTextContent(
      "1",
    );
    expect(within(card).getByText("Degree").nextSibling).toHaveTextContent("1");
    expect(within(card).getByText("Other links").nextSibling).toHaveTextContent(
      "0",
    );
    expect(within(card).getByRole("link", { name: "Open" })).toHaveAttribute(
      "href",
      "/catalog/acme/sales/member/customers",
    );

    // Nodes not linked to customers are dimmed.
    const opacity = (name: string) =>
      screen
        .getByRole("button", { name })
        .closest("g")
        ?.getAttribute("opacity");
    expect(opacity("Page Travel policy")).toBe("0.25");
    expect(opacity("Table acme.sales.refunds")).toBe("0.25");
    expect(opacity("Table acme.sales.orders")).toBe("0.25");
    expect(opacity("Table acme.sales.customers")).toBe("1");
    expect(
      container.querySelector('[data-label-for="table:acme.sales.customers"]'),
    ).toHaveAttribute("opacity", "1");
    expect(
      container.querySelector('[data-label-for="page:p2"]'),
    ).toHaveAttribute("opacity", "0.25");
    // The remaining edges do not touch customers.
    expect(container.querySelectorAll('line[opacity="0.15"]')).toHaveLength(4);
  });

  it("keeps the selection open while dragging the canvas", async () => {
    const { container } = renderGraph();
    await userEvent.click(
      await screen.findByRole("button", { name: "Table acme.sales.orders" }),
    );
    expect(screen.getByTestId("selection-card")).toBeInTheDocument();

    // A drag on the canvas pans but is not a click on it.
    const canvas = canvasEl(container);
    fireEvent.pointerDown(canvas, {
      clientX: 100,
      clientY: 100,
      pointerId: 1,
      isPrimary: true,
    });
    fireEvent.pointerMove(canvas, {
      clientX: 140,
      clientY: 120,
      pointerId: 1,
      isPrimary: true,
    });
    fireEvent.pointerUp(canvas, { pointerId: 1 });
    expect(screen.getByTestId("selection-card")).toBeInTheDocument();

    // A fresh press that stays put still clears it.
    fireEvent.pointerDown(canvas, {
      clientX: 100,
      clientY: 100,
      pointerId: 1,
      isPrimary: true,
    });
    fireEvent.pointerUp(canvas, { pointerId: 1 });
    fireEvent.click(canvas);
    expect(screen.queryByTestId("selection-card")).not.toBeInTheDocument();
  });

  it("fetches a selected page's description and links to the page", async () => {
    const getPage = vi.fn(financeRpc.pages?.getPage);
    renderGraph({ ...financeRpc, pages: { ...financeRpc.pages, getPage } });
    await userEvent.click(
      await screen.findByRole("button", { name: "Page Revenue policy" }),
    );
    const card = await screen.findByTestId("selection-card");
    expect(
      within(card).getByText("Quarterly revenue rules for the sales schema."),
    ).toBeInTheDocument();
    expect(getPage).toHaveBeenCalled();
    expect(within(card).getByRole("link", { name: "Open" })).toHaveAttribute(
      "href",
      "/pages/p1",
    );
  });

  it("zooms around the pointer with the mouse wheel", async () => {
    const { container } = renderGraph();
    await screen.findByRole("button", { name: "Page Travel policy" });
    const viewport = container.querySelector('[data-testid="graph-viewport"]')!;
    const svg = container.querySelector(
      'svg[aria-label="Graph of domain finance"]',
    ) as SVGSVGElement;
    svg.getScreenCTM = () => null;
    const scale = () =>
      Number(viewport.getAttribute("transform")!.match(/scale\(([^)]+)\)/)![1]);
    const initial = scale();
    fireEvent.wheel(svg, { deltaY: -1, clientX: 500, clientY: 300 });
    expect(scale()).toBeGreaterThan(initial);
    fireEvent.wheel(svg, { deltaY: 1, clientX: 500, clientY: 300 });
    expect(scale()).toBeCloseTo(initial);
  });

  it("pans by dragging the canvas and zooms with the buttons", async () => {
    const { container } = renderGraph();
    // Wait for the last data to land, so the final fit has committed.
    await screen.findByRole("button", { name: "Page Travel policy" });
    const viewport = container.querySelector(
      '[data-testid="graph-viewport"]',
    ) as SVGGElement;
    // The fit re-runs as the pages and their links land; wait until the
    // transform has held steady across a few polls before reading it.
    const seen: string[] = [];
    await waitFor(() => {
      seen.push(viewport.getAttribute("transform")!);
      if (seen.length < 3 || new Set(seen.slice(-3)).size !== 1)
        throw new Error("fit has not settled yet");
    });
    const initial = seen[seen.length - 1];

    const canvas = canvasEl(container);
    fireEvent.pointerDown(canvas, {
      clientX: 100,
      clientY: 100,
      pointerId: 1,
      isPrimary: true,
    });
    // A press does not move the view, so this is the drag's base.
    const [, bx, by, bs] = viewport
      .getAttribute("transform")!
      .match(/translate\((-?[\d.]+) (-?[\d.]+)\) scale\(([\d.]+)\)/)!;
    fireEvent.pointerMove(canvas, {
      clientX: 160,
      clientY: 40,
      pointerId: 1,
      isPrimary: true,
    });
    const moved = `translate(${parseFloat(bx) + 60} ${parseFloat(by) - 60}) scale(${bs})`;
    expect(viewport.getAttribute("transform")).toBe(moved);
    fireEvent.pointerUp(canvas, { pointerId: 1 });

    await userEvent.click(screen.getByRole("button", { name: "Zoom in" }));
    const [, , , zoomed] = viewport
      .getAttribute("transform")!
      .match(/translate\((-?[\d.]+) (-?[\d.]+)\) scale\(([\d.]+)\)/)!;
    expect(parseFloat(zoomed)).toBeCloseTo(parseFloat(bs) * 1.25);
    // Zooming out undoes the zoom, not the drag.
    await userEvent.click(screen.getByRole("button", { name: "Zoom out" }));
    const afterZoom = viewport
      .getAttribute("transform")!
      .match(/translate\((-?[\d.]+) (-?[\d.]+)\) scale\(([\d.]+)\)/)!;
    expect(Number(afterZoom[1])).toBeCloseTo(Number(bx) + 60);
    expect(Number(afterZoom[2])).toBeCloseTo(Number(by) - 60);
    expect(Number(afterZoom[3])).toBeCloseTo(Number(bs));

    await userEvent.click(
      screen.getByRole("button", { name: "Fit whole graph" }),
    );
    expect(viewport.getAttribute("transform")).toBe(initial);
  });

  it("pans and zooms from the focused canvas without consuming node arrows", async () => {
    const { container } = renderGraph();
    await screen.findByRole("button", { name: "Page Travel policy" });
    const canvas = canvasEl(container);
    expect(canvas).toHaveAttribute("tabindex", "0");
    expect(canvas).toHaveAttribute("role", "group");
    expect(canvas.className).toContain("focus-visible:outline-2");
    expect(canvas.className).toContain("focus-visible:outline-foreground");
    expect(canvas.className).toContain("focus-visible:outline-offset-2");
    expect(canvas.getAttribute("aria-label")).toMatch(/arrow keys.*\+.*-.*0/i);

    const viewport = container.querySelector(
      '[data-testid="graph-viewport"]',
    ) as SVGGElement;
    const seen: string[] = [];
    await waitFor(() => {
      seen.push(viewport.getAttribute("transform")!);
      if (seen.length < 3 || new Set(seen.slice(-3)).size !== 1)
        throw new Error("fit has not settled yet");
    });
    const initial = seen[seen.length - 1];
    const readView = () => {
      const match = viewport
        .getAttribute("transform")!
        .match(/translate\((-?[\d.]+) (-?[\d.]+)\) scale\(([\d.]+)\)/);
      expect(match).not.toBeNull();
      return {
        x: Number(match![1]),
        y: Number(match![2]),
        scale: Number(match![3]),
      };
    };
    const base = readView();
    canvas.focus();
    fireEvent.keyDown(canvas, { key: "ArrowRight" });
    expect(readView().x).toBeCloseTo(base.x + 40);
    fireEvent.keyDown(canvas, { key: "ArrowDown" });
    expect(readView().y).toBeCloseTo(base.y + 40);
    fireEvent.keyDown(canvas, { key: "ArrowRight", shiftKey: true });
    expect(readView().x).toBeCloseTo(base.x + 160);

    const panned = readView();
    fireEvent.keyDown(canvas, { key: "+" });
    expect(readView().scale).toBeCloseTo(panned.scale * 1.25);
    fireEvent.keyDown(canvas, { key: "-" });
    expect(readView().scale).toBeCloseTo(panned.scale);
    fireEvent.keyDown(canvas, { key: "0" });
    expect(viewport.getAttribute("transform")).toBe(initial);

    const node = await screen.findByRole("button", {
      name: "Table acme.sales.orders",
    });
    node.focus();
    const beforeNodeArrow = viewport.getAttribute("transform");
    fireEvent.keyDown(node, { key: "ArrowRight" });
    expect(viewport.getAttribute("transform")).toBe(beforeNodeArrow);
  });

  it("leaves modified browser shortcuts untouched", async () => {
    const { container } = renderGraph();
    await screen.findByRole("button", { name: "Page Travel policy" });
    const canvas = canvasEl(container);
    const viewport = container.querySelector(
      '[data-testid="graph-viewport"]',
    ) as SVGGElement;
    canvas.focus();
    fireEvent.keyDown(canvas, { key: "ArrowRight" });
    const panned = viewport.getAttribute("transform");

    for (const init of [
      { key: "0", ctrlKey: true },
      { key: "-", metaKey: true },
      { key: "ArrowLeft", altKey: true },
    ]) {
      const event = new KeyboardEvent("keydown", {
        ...init,
        bubbles: true,
        cancelable: true,
      });
      act(() => canvas.dispatchEvent(event));
      expect(viewport.getAttribute("transform")).toBe(panned);
      expect(event.defaultPrevented).toBe(false);
    }
  });

  it.each([59, 60])(
    "opens a %i-page domain with every circle in the fit view",
    async (pageCount) => {
      const pages = Array.from({ length: pageCount }, (_, i) => ({
        name: `pages/p${i}`,
        displayName: `Revenue policy ${i}`,
      }));
      const { container } = renderGraph({
        ...financeRpc,
        snippets: { listSnippets: () => ({ snippets: [] }) },
        pages: {
          listPages: () => ({ pages }),
          listPageAssetLinks: () => ({ assetLinks: [] }),
        },
      });
      await screen.findByRole("button", {
        name: `Page Revenue policy ${pageCount - 1}`,
      });
      const viewport = container.querySelector(
        '[data-testid="graph-viewport"]',
      ) as SVGGElement;
      const seen: string[] = [];
      await waitFor(() => {
        seen.push(viewport.getAttribute("transform")!);
        if (seen.length < 3 || new Set(seen.slice(-3)).size !== 1)
          throw new Error("fit has not settled yet");
      });
      const initial = seen[seen.length - 1];
      const [, tx, ty, scale] = initial.match(
        /translate\((-?[\d.]+) (-?[\d.]+)\) scale\(([\d.]+)\)/,
      )!;
      for (const circle of container.querySelectorAll(
        '[data-graph-node] > circle[role="button"]',
      )) {
        const [, x, y] = circle
          .parentElement!.getAttribute("transform")!
          .match(/translate\((-?[\d.]+) (-?[\d.]+)\)/)!;
        const r = Number(circle.getAttribute("r")) * Number(scale);
        const sx = Number(x) * Number(scale) + Number(tx);
        const sy = Number(y) * Number(scale) + Number(ty);
        expect(sx - r).toBeGreaterThanOrEqual(0);
        expect(sx + r).toBeLessThanOrEqual(1000 - CONTROLS_RESERVE.width);
        expect(sy - r).toBeGreaterThanOrEqual(0);
        expect(sy + r).toBeLessThanOrEqual(620);
      }
      await userEvent.click(screen.getByRole("button", { name: "Zoom in" }));
      await userEvent.click(
        screen.getByRole("button", { name: "Fit whole graph" }),
      );
      expect(viewport.getAttribute("transform")).toBe(initial);
      for (let i = 0; i < 20; i++)
        await userEvent.click(screen.getByRole("button", { name: "Zoom out" }));
      const zoomedOutScale = Number(
        viewport.getAttribute("transform")!.match(/scale\(([\d.]+)\)/)![1],
      );
      expect(zoomedOutScale).toBeCloseTo(Math.min(0.3, Number(scale)));
    },
  );

  it("reserves the controls corner for initial fit and reset", async () => {
    const fit = vi.spyOn(graphLib, "fitGraphView");
    try {
      renderGraph();
      await screen.findByRole("button", { name: "Page Travel policy" });
      expect(fit).toHaveBeenCalled();
      expect(
        fit.mock.calls.every(
          (call) =>
            call[1] === DEFAULT_VIEWPORT &&
            call[2] === LEGEND_RESERVE &&
            call[3] === CONTROLS_RESERVE,
        ),
      ).toBe(true);
      fit.mockClear();
      await userEvent.click(
        screen.getByRole("button", { name: "Fit whole graph" }),
      );
      expect(fit).toHaveBeenCalled();
      expect(
        fit.mock.calls.every(
          (call) =>
            call[1] === DEFAULT_VIEWPORT &&
            call[2] === LEGEND_RESERVE &&
            call[3] === CONTROLS_RESERVE,
        ),
      ).toBe(true);
    } finally {
      fit.mockRestore();
    }
  });

  it("preserves zoom on a parent render when the domain has no pages", async () => {
    function Parent() {
      const [, setCount] = useState(0);
      return (
        <>
          <button onClick={() => setCount((count) => count + 1)}>
            Rerender
          </button>
          <DomainGraph domainId="finance" />
        </>
      );
    }
    const { container } = renderWithProviders(<Parent />, {
      rpc: { ...financeRpc, pages: { listPages: () => ({ pages: [] }) } },
    });
    await screen.findByRole("button", { name: "Table acme.sales.customers" });
    await userEvent.click(screen.getByRole("button", { name: "Zoom in" }));
    const viewport = container.querySelector('[data-testid="graph-viewport"]')!;
    const zoomed = viewport.getAttribute("transform");
    await userEvent.click(screen.getByRole("button", { name: "Rerender" }));
    expect(viewport.getAttribute("transform")).toBe(zoomed);
  });

  it("covers the canvas edge to edge with a dotted background", async () => {
    const { container } = renderGraph();
    await screen.findByRole("button", { name: "Domain finance" });
    // The dots are CSS on the canvas element, so they fill it at every pan
    // and zoom; the old letterboxed SVG pattern is gone.
    const canvas = canvasEl(container);
    expect(canvas.className).toContain("radial-gradient");
    expect(canvas.className).toContain("16px");
    expect(
      container.querySelector('rect[fill^="url(#domain-graph-dots"]'),
    ).toBeNull();
  });

  it("sizes the canvas to the remaining viewport height", async () => {
    const { container } = renderGraph();
    await screen.findByRole("button", { name: "Domain finance" });
    const canvas = canvasEl(container);
    expect(canvas.className).toContain("100vh");
    expect(canvas.className).toContain("420px");
  });

  it("keeps controls and legend in the canvas and the selection beside it", async () => {
    const { container } = renderGraph();
    await userEvent.click(
      await screen.findByRole("button", { name: "Table acme.sales.orders" }),
    );
    const canvas = canvasEl(container);
    const panel = screen.getByTestId("selection-card");
    expect(canvas).toContainElement(screen.getByTestId("graph-controls"));
    expect(canvas).toContainElement(screen.getByTestId("graph-legend"));
    expect(canvas).not.toContainElement(panel);
    expect(panel.className).toContain("h-full");
    await userEvent.click(
      screen.getByRole("button", { name: "Page Travel policy" }),
    );
    expect(canvas).not.toContainElement(screen.getByTestId("selection-card"));
  });

  it("docks the panel on the right for nodes on either side", async () => {
    const { container } = renderGraph();
    await screen.findByRole("button", { name: "Page Travel policy" });
    const nodes = Array.from(
      container.querySelectorAll('[data-graph-node] > circle[role="button"]'),
    );
    for (const node of [nodes[0], nodes[nodes.length - 1]]) {
      await userEvent.click(node);
      const panel = screen.getByTestId("selection-card");
      expect(canvasEl(container).nextElementSibling).toBe(panel);
    }
  });

  it("refetches the aggregated page links after a page-link mutation", async () => {
    const listPageAssetLinks = vi.fn(() => ({ assetLinks: [] }));
    const { result } = renderHookWithProviders(
      () => ({
        links: useListAllPageAssetLinks(["p1"]),
        createLink: useCreatePageAssetLink(),
      }),
      { rpc: { pages: { listPageAssetLinks } } },
    );
    await waitFor(() => expect(result.current.links.isSuccess).toBe(true));
    const readsAfterLoad = listPageAssetLinks.mock.calls.length;

    await result.current.createLink.mutateAsync({
      pageId: "p1",
      category: "RELATED_ASSETS",
      assetType: "ASSET_TYPE_UC_TABLE",
      assetId: "acme.sales.orders",
    });

    // The link mutation invalidates the method key the aggregate extends.
    await waitFor(() =>
      expect(listPageAssetLinks.mock.calls.length).toBeGreaterThan(
        readsAfterLoad,
      ),
    );
  });

  it("shows the empty state for a domain without tables or knowledge", async () => {
    renderGraph({
      domains: {
        getDomain: financeRpc.domains?.getDomain,
        listDomainAssets: () => ({ assets: [] }),
      },
      snippets: { listSnippets: () => ({ snippets: [] }) },
      pages: {
        listPages: () => ({ pages: [] }),
        getPage: financeRpc.pages?.getPage,
      },
    });
    expect(
      await screen.findByText("No tables or knowledge in this domain yet."),
    ).toBeInTheDocument();
  });

  it("surfaces a failed domain read through QueryState", async () => {
    renderGraph({
      ...financeRpc,
      domains: {
        ...financeRpc.domains,
        getDomain: () => {
          throw new ConnectError("denied", Code.PermissionDenied);
        },
      },
    });
    expect(await screen.findByRole("alert")).toHaveTextContent("denied");
  });

  it("gives each canvas control a tooltip title", async () => {
    const { container } = renderGraph();
    const controls = await waitFor(() => {
      const el = container.querySelector('[data-testid="graph-controls"]');
      expect(el).not.toBeNull();
      return el as HTMLElement;
    });
    for (const title of ["Zoom in", "Zoom out", "Fit whole graph"]) {
      expect(within(controls).getByTitle(title)).toHaveAttribute(
        "aria-label",
        title,
      );
    }
    expect(
      within(controls).getByTitle("Fit whole graph").querySelector("svg"),
    ).toHaveClass("lucide-expand");
  });
});

describe("typed relationship graph", () => {
  it.each(["mouse", "keyboard"])(
    "reserves selected relationship labels after %s selection",
    async (method) => {
      const reservation = vi.spyOn(graphLib, "reservePriorityGraphLabels");
      const cull = vi.spyOn(graphLib, "cullRelationshipLabels");
      const callouts = vi.spyOn(graphLib, "addRelationshipCallouts");
      const repair = vi.spyOn(graphLib, "repairSelectedNodeLabels");
      try {
        renderGraph(typedRpc);
        const customer = await screen.findByRole("button", {
          name: "Class Customer",
        });
        if (method === "mouse") await userEvent.click(customer);
        else {
          customer.focus();
          await userEvent.keyboard("{Enter}");
        }
        await screen.findByTestId("selection-card");
        expect(
          reservation.mock.calls.some((call) => call[4] === "page:customer"),
        ).toBe(true);
        expect(
          cull.mock.calls.some(
            (call) =>
              call[9] === "page:customer" && typeof call[7]?.start === "number",
          ),
        ).toBe(true);
        const selectedRepair = repair.mock.calls.findLast(
          (call) => call[2] === "page:customer",
        );
        expect(selectedRepair).toBeDefined();
        expect(
          callouts.mock.results.some(
            (result) => result.value === selectedRepair?.[4],
          ),
        ).toBe(true);
      } finally {
        reservation.mockRestore();
        cull.mockRestore();
        callouts.mockRestore();
        repair.mockRestore();
      }
    },
  );

  it("does not reuse prior placements after the graph content changes", async () => {
    const spy = vi.spyOn(graphLib, "cullRelationshipLabels");
    let linked = false;
    function Parent() {
      const create = useCreatePageAssetLink();
      return (
        <>
          <button
            onClick={() =>
              create.mutate({
                pageId: "customer",
                category: "SOURCE",
                assetType: "ASSET_TYPE_UC_TABLE",
                assetId: "acme.sales.orders",
              })
            }
          >
            Add graph link
          </button>
          <DomainGraph domainId="finance" />
        </>
      );
    }
    try {
      const { container } = renderWithProviders(<Parent />, {
        rpc: {
          ...typedRpc,
          pages: {
            ...typedRpc.pages,
            listPageAssetLinks: (request) => ({
              assetLinks:
                linked &&
                request.pageId === "customer" &&
                request.category === "SOURCE"
                  ? [
                      {
                        assetType: "ASSET_TYPE_UC_TABLE",
                        assetId: "acme.sales.orders",
                      },
                    ]
                  : [],
            }),
            createPageAssetLink: () => {
              linked = true;
              return {};
            },
          },
        },
      });
      await screen.findByRole("button", { name: "Class Customer" });
      await userEvent.click(screen.getByRole("button", { name: "Zoom in" }));
      const before = spy.mock.calls.length;
      await userEvent.click(
        screen.getByRole("button", { name: "Add graph link" }),
      );
      await waitFor(() =>
        expect(
          container.querySelector(
            'path[data-edge-type="asset-link"], line[data-edge-type="asset-link"]',
          ) ||
            spy.mock.calls
              .slice(before)
              .some((call) =>
                call[6]?.some((edge) => edge.type === "asset-link"),
              ),
        ).toBeTruthy(),
      );
      const changed = spy.mock.calls
        .slice(before)
        .find((call) => call[6]?.some((edge) => edge.type === "asset-link"));
      expect(changed?.[8]).toEqual([]);
    } finally {
      spy.mockRestore();
    }
  });

  it.each([
    [1104, 816, 692],
    [944, 656, 512],
  ])(
    "keeps the ontology-demo relationship labels through page fit and zoom at %i px",
    async (wide, docked, height) => {
      const id = (n: number) =>
        `10000000-0000-4000-8000-${String(n).padStart(12, "0")}`;
      const resource = (n: number) => `pages/${id(n)}`;
      const base = (n: number, displayName: string, pageType: string) => ({
        name: resource(n),
        displayName,
        pageType,
        domain: "domains/ontology-demo",
      });
      const pages = [
        base(1, "Party", "CLASS"),
        base(2, "Customer", "CLASS"),
        base(3, "Order", "CLASS"),
        ...[
          [10, "Customer name", 2],
          [11, "Customer email", 2],
          [12, "Loyalty tier", 2],
          [13, "Order total", 3],
          [14, "Order date", 3],
          [15, "Order margin", 3],
        ].map(([n, name, owner]) => ({
          ...base(n as number, name as string, "PROPERTY"),
          appliesTo: resource(owner as number),
        })),
        {
          ...base(21, "Placed by", "RELATIONSHIP"),
          origin: resource(3),
          destination: resource(2),
          cardinality: "MANY_TO_ONE",
        },
        {
          ...base(20, "Places", "RELATIONSHIP"),
          origin: resource(2),
          destination: resource(3),
          cardinality: "ONE_TO_MANY",
        },
        {
          ...base(22, "Related party", "RELATIONSHIP"),
          origin: resource(3),
          destination: resource(1),
          cardinality: "MANY_TO_ONE",
        },
        base(30, "Ontology demo guide", "DEFAULT"),
      ];
      const links = [
        {
          pageId: id(2),
          category: "CHILD_OF",
          assetType: "ASSET_TYPE_ACCOUNT_PAGE",
          assetId: id(1),
        },
        {
          pageId: id(2),
          category: "DATA_MAPPING",
          assetType: "ASSET_TYPE_UC_TABLE",
          assetId: "acme_enterprise.sales.customers",
        },
        {
          pageId: id(3),
          category: "DATA_MAPPING",
          assetType: "ASSET_TYPE_UC_TABLE",
          assetId: "acme_enterprise.sales.order_margins",
        },
        {
          pageId: id(3),
          category: "DATA_MAPPING",
          assetType: "ASSET_TYPE_UC_TABLE",
          assetId: "acme_enterprise.sales.orders",
        },
      ];
      const rpc: RpcHandlers = {
        domains: {
          getDomain: () => ({
            domain: {
              name: "domains/ontology-demo",
              domainId: "ontology-demo",
              tagKey: "ontology-demo",
            },
          }),
          listDomainAssets: () => ({ assets: [] }),
        },
        snippets: { listSnippets: () => ({ snippets: [] }) },
        pages: {
          listPages: () => ({ pages }),
          listPageAssetLinks: (request) => ({
            assetLinks: links.filter(
              (link) =>
                link.pageId === request.pageId &&
                link.category === request.category,
            ),
          }),
          getPage: (request) => ({
            page: pages.find((page) => page.name === `pages/${request.pageId}`),
          }),
        },
      };
      const { container } = renderWithProviders(
        <DomainGraph domainId="ontology-demo" />,
        { rpc },
      );
      await screen.findByRole("button", { name: "Class Customer" });
      const canvas = canvasEl(container);
      vi.spyOn(canvas, "getBoundingClientRect").mockImplementation(
        () =>
          ({
            width: screen.queryByTestId("selection-card") ? docked : wide,
            height,
          }) as DOMRect,
      );
      fireEvent(window, new Event("resize"));
      const labels = () =>
        [20, 21, 22].map((n) =>
          container.querySelector(
            `text[data-relationship-label="${resource(n)}"]`,
          ),
        );
      await waitFor(() => expect(labels().every(Boolean)).toBe(true));
      await userEvent.click(screen.getByRole("button", { name: "Zoom in" }));
      expect(labels().every(Boolean)).toBe(true);
      await userEvent.click(
        screen.getByRole("button", { name: "Fit whole graph" }),
      );
      await userEvent.click(
        screen.getByRole("button", { name: "Class Customer" }),
      );
      await screen.findByTestId("selection-card");
      fireEvent(window, new Event("resize"));
      await waitFor(() => expect(labels().every(Boolean)).toBe(true));
      await userEvent.click(screen.getByRole("button", { name: "Zoom in" }));
      expect(labels().every(Boolean)).toBe(true);
      await userEvent.click(
        screen.getByRole("button", { name: "Fit whole graph" }),
      );
      await userEvent.click(
        screen.getByRole("button", { name: "Class Order" }),
      );
      expect(labels().every(Boolean)).toBe(true);
      await userEvent.click(screen.getByRole("button", { name: "Zoom in" }));
      expect(labels().every(Boolean)).toBe(true);
    },
  );

  it("passes prior inline labels to reservation and culling during pan", async () => {
    const reserve = vi.spyOn(graphLib, "reservePriorityGraphLabels");
    const cull = vi.spyOn(graphLib, "cullRelationshipLabels");
    const callouts = vi.spyOn(graphLib, "addRelationshipCallouts");
    try {
      const baseList = typedRpc.pages!.listPages!;
      const crowded: RpcHandlers = {
        ...typedRpc,
        pages: {
          ...typedRpc.pages,
          listPages: async (request, context) => {
            const response = await baseList(request, context);
            return {
              ...response,
              pages: [
                ...(response.pages ?? []),
                ...[
                  "Gross revenue",
                  "Customer orders",
                  "Two tables",
                  "Active customer segment",
                ].map((displayName, i) => ({
                  name: `pages/crowd-${i}`,
                  displayName,
                })),
              ],
            };
          },
          listPageAssetLinks: (request) => ({
            assetLinks:
              request.pageId === "crowd-2" &&
              request.category === "RELATED_ASSETS"
                ? [
                    {
                      name: "links/customers",
                      assetType: "ASSET_TYPE_UC_TABLE",
                      assetId: "acme.sales.customers",
                    },
                    {
                      name: "links/orders",
                      assetType: "ASSET_TYPE_UC_TABLE",
                      assetId: "acme.sales.orders",
                    },
                  ]
                : [],
          }),
        },
      };
      const { container } = renderGraph(crowded);
      await screen.findByRole("button", { name: "Class Customer" });
      const canvas = canvasEl(container);
      vi.spyOn(canvas, "getBoundingClientRect").mockReturnValue({
        width: 500,
        height: 420,
      } as DOMRect);
      fireEvent(window, new Event("resize"));
      await userEvent.click(
        screen.getByRole("button", { name: "Fit whole graph" }),
      );
      const priorLabels = callouts.mock.results.at(-1)!.value;
      const previous = priorLabels.filter((label) => !label.callout);
      const priorCallouts = priorLabels.filter((label) => label.callout);
      expect(previous.length).toBeGreaterThan(0);
      expect(priorCallouts.length).toBeGreaterThan(0);
      const beforeReserve = reserve.mock.calls.length,
        beforeCull = cull.mock.calls.length;
      fireEvent.pointerDown(canvas, {
        clientX: 100,
        clientY: 100,
        pointerId: 1,
        isPrimary: true,
      });
      fireEvent.pointerMove(canvas, {
        clientX: 104,
        clientY: 100,
        pointerId: 1,
        isPrimary: true,
      });
      fireEvent.pointerUp(canvas, {
        clientX: 104,
        clientY: 100,
        pointerId: 1,
        isPrimary: true,
      });
      await waitFor(() => {
        expect(
          reserve.mock.calls
            .slice(beforeReserve)
            .some(
              (call) =>
                JSON.stringify(call[7]) === JSON.stringify(previous) &&
                priorCallouts.every((label) => call[8]?.has(label.id)),
            ),
        ).toBe(true);
        expect(
          cull.mock.calls
            .slice(beforeCull)
            .some(
              (call) =>
                JSON.stringify(call[8]) === JSON.stringify(previous) &&
                priorCallouts.every((label) =>
                  call[7]?.excludedCalloutIds?.has(label.id),
                ),
            ),
        ).toBe(true);
      });
    } finally {
      reserve.mockRestore();
      cull.mockRestore();
      callouts.mockRestore();
    }
  });

  it("carries the previous committed edge labels into the next zoom", async () => {
    const spy = vi.spyOn(graphLib, "cullRelationshipLabels");
    try {
      renderGraph(typedRpc);
      await screen.findByRole("button", { name: "Class Customer" });
      const previous = spy.mock.results.at(-1)!.value;
      expect(previous.length).toBeGreaterThan(0);
      const before = spy.mock.calls.length;
      await userEvent.click(screen.getByRole("button", { name: "Zoom in" }));
      const after = spy.mock.results.at(-1)!.value;
      expect(
        after.some((label) =>
          previous.some(
            (old) =>
              old.id === label.id &&
              Math.abs(old.x - label.x) < 1e-7 &&
              Math.abs(old.y - label.y) < 1e-7,
          ),
        ),
      ).toBe(true);
      await waitFor(() =>
        expect(
          spy.mock.calls
            .slice(before)
            .some((call) =>
              call[8]?.some((label) =>
                previous.some((old) => old.id === label.id),
              ),
            ),
        ).toBe(true),
      );
    } finally {
      spy.mockRestore();
    }
  });

  it("keeps callout history for zoom but clears it on resize and context changes", async () => {
    const synthetic: graphLib.VisibleGraphLabel = {
      id: "pages/callout-test",
      text: "Callout",
      x: 210,
      y: 100,
      anchor: "middle",
      baseline: "central",
      box: { minX: 185, maxX: 235, minY: 92, maxY: 108 },
      callout: true,
      leader: { x: 150, y: 100, endX: 185, endY: 100 },
    };
    const spy = vi
      .spyOn(graphLib, "addRelationshipCallouts")
      .mockImplementation((_paths, _layout, _view, _nodes, labels) => [
        ...labels,
        synthetic,
      ]);
    try {
      const { container } = renderGraph(typedRpc);
      await screen.findByRole("button", { name: "Class Customer" });
      const rect = vi
        .spyOn(canvasEl(container), "getBoundingClientRect")
        .mockReturnValue({ width: 944, height: 512 } as DOMRect);
      fireEvent(window, new Event("resize"));
      await waitFor(() => expect(spy.mock.calls.at(-1)?.[5].width).toBe(944));
      await userEvent.click(screen.getByRole("button", { name: "Zoom in" }));
      expect(spy.mock.calls.at(-1)?.[7]?.previous).toContainEqual(synthetic);
      rect.mockReturnValue({ width: 656, height: 512 } as DOMRect);
      fireEvent(window, new Event("resize"));
      await waitFor(() => expect(spy.mock.calls.at(-1)?.[5].width).toBe(656));
      expect(spy.mock.calls.at(-1)?.[7]?.previous).toEqual([]);
      rect.mockReturnValue({ width: 944, height: 512 } as DOMRect);
      fireEvent(window, new Event("resize"));
      await waitFor(() => expect(spy.mock.calls.at(-1)?.[5].width).toBe(944));
      expect(spy.mock.calls.at(-1)?.[7]?.previous).toEqual([]);
      let before = spy.mock.calls.length;
      await userEvent.click(screen.getByRole("button", { name: "Legend" }));
      expect(spy.mock.calls.slice(before)[0][7]?.previous).toEqual([]);
      before = spy.mock.calls.length;
      await userEvent.click(
        screen.getByRole("button", { name: "Class Customer" }),
      );
      expect(spy.mock.calls.slice(before)[0][7]?.previous).toEqual([]);
    } finally {
      spy.mockRestore();
    }
  });

  it("renders a non-scaling muted callout leader on the graph", async () => {
    const spy = vi
      .spyOn(graphLib, "addRelationshipCallouts")
      .mockImplementation((_paths, _layout, _view, _nodes, labels) => [
        ...labels,
        {
          id: "pages/callout-test",
          text: "Callout",
          x: 210,
          y: 100,
          anchor: "middle",
          baseline: "central",
          box: { minX: 185, maxX: 235, minY: 92, maxY: 108 },
          callout: true,
          leader: { x: 150, y: 100, endX: 185, endY: 100 },
        },
      ]);
    try {
      const { container } = renderGraph(typedRpc);
      await screen.findByRole("button", { name: "Class Customer" });
      const line = container.querySelector(
        '[data-relationship-leader="pages/callout-test"]',
      );
      expect(line).toBeInTheDocument();
      expect(line).toHaveAttribute("data-relationship-callout");
      expect(line).toHaveAttribute("aria-hidden", "true");
      expect(line).toHaveAttribute("vector-effect", "non-scaling-stroke");
      expect(line).toHaveAttribute("stroke-width", "1");
      expect(line).toHaveClass("stroke-muted-foreground/60");
    } finally {
      spy.mockRestore();
    }
  });

  it("renders a clipped leader to the box edge rather than the text centre", async () => {
    const spy = vi.spyOn(graphLib, "cullRelationshipLabels").mockReturnValue([
      {
        id: "pages/buys",
        text: "Buys",
        x: 210,
        y: 100,
        anchor: "middle",
        baseline: "central",
        box: { minX: 185, maxX: 235, minY: 92, maxY: 108 },
        leader: { x: 175, y: 100, endX: 185, endY: 100 },
      },
    ]);
    try {
      const { container } = renderGraph(typedRpc);
      await screen.findByRole("button", { name: "Class Customer" });
      const line = container.querySelector(
        '[data-relationship-leader="pages/buys"]',
      );
      expect(line).toHaveAttribute("x1", "175");
      expect(line).toHaveAttribute("x2", "185");
      expect(line).toHaveAttribute("y2", "100");
    } finally {
      spy.mockRestore();
    }
  });

  it("dims relationship labels with their edges when an unrelated node is selected", async () => {
    const { container } = renderGraph(typedRpc);
    await userEvent.click(
      await screen.findByRole("button", { name: "Table acme.sales.refunds" }),
    );
    const labels = container.querySelectorAll("text[data-relationship-label]");
    expect(labels.length).toBeGreaterThan(0);
    for (const label of labels)
      expect(label).toHaveAttribute("opacity", "0.15");
  });

  it("keeps an untyped-linked relationship node navigable as well as its edge", async () => {
    const { container } = renderGraph({
      ...typedRpc,
      pages: {
        ...typedRpc.pages,
        listPageAssetLinks: (request) => ({
          assetLinks:
            request.pageId === "buys" && request.category === "SOURCE"
              ? [
                  {
                    name: "pages/buys/links/source",
                    assetType: "ASSET_TYPE_UC_TABLE",
                    assetId: "acme.sales.orders",
                  },
                ]
              : [],
        }),
        getPage: () => ({
          page: {
            name: "pages/buys",
            displayName: "Buys",
            pageType: "RELATIONSHIP",
            origin: "pages/customer",
            destination: "pages/order",
          },
        }),
      },
    });
    await userEvent.click(
      await screen.findByRole("button", { name: "Relationship Buys" }),
    );
    const panel = screen.getByTestId("selection-card");
    expect(within(panel).getByRole("link", { name: "Open" })).toHaveAttribute(
      "href",
      "/pages/buys",
    );
    expect(panel).toHaveTextContent("Page · Relationship");
    expect(
      container.querySelector('[data-relationship="pages/buys"]')!.closest("a"),
    ).toHaveAttribute("href", "/pages/buys");
  });

  it("draws separate directed paths including a visible self-loop and preserves class nodes", async () => {
    const { container } = renderGraph(typedRpc);
    await screen.findByRole("button", { name: "Class Customer" });
    const legend = screen.getByTestId("graph-legend");
    expect(within(legend).getByText("Relationships (5)")).toBeInTheDocument();
    expect(
      legend.querySelector("[data-legend-relationship-edge]"),
    ).toBeInTheDocument();
    const paths = [
      ...container.querySelectorAll<SVGPathElement>("path[data-relationship]"),
    ];
    expect(paths).toHaveLength(4);
    expect(new Set(paths.map((path) => path.getAttribute("d"))).size).toBe(4);
    for (const path of paths) {
      expect(path.getAttribute("marker-end")).toMatch(/^url\(#.+\)$/);
      expect(path.querySelector("title")?.textContent).toBeTruthy();
    }
    expect(
      container
        .querySelector('[data-relationship="pages/refers"]')
        ?.getAttribute("d"),
    ).toContain("C");
    expect(
      screen.queryByRole("button", { name: "Relationship Buys" }),
    ).not.toBeInTheDocument();
    expect(
      screen.getByRole("button", { name: "Class Order" }),
    ).toBeInTheDocument();
    expect(
      screen.queryByRole("button", { name: /hidden/i }),
    ).not.toBeInTheDocument();
    expect(
      screen.getByText(
        "1 relationship cannot be drawn because both endpoints must be readable classes in this domain.",
      ),
    ).toBeInTheDocument();
    const labels = container.querySelectorAll("text[data-relationship-label]");
    expect(labels.length).toBeGreaterThan(0);
    const viewport = container.querySelector('[data-testid="graph-viewport"]')!;
    const scale = Number(
      viewport.getAttribute("transform")!.match(/scale\(([^)]+)\)/)![1],
    );
    for (const label of labels)
      expect(Number(label.getAttribute("font-size")) * scale).toBeCloseTo(12);
    await userEvent.click(
      screen.getByRole("button", { name: "Class Customer" }),
    );
    expect(
      within(screen.getByTestId("selection-card")).getByText("Relationships"),
    ).toBeInTheDocument();
  });

  it("exposes every relationship's full label, endpoints and cardinality in a keyboard-accessible list", async () => {
    renderGraph(typedRpc);
    const list = await screen.findByRole("region", { name: "Relationships" });
    const links = within(list).getAllByRole("link");
    expect(links).toHaveLength(4);
    expect(
      within(list).getByRole("link", {
        name: /Buys.*Customer.*Order.*Many to one/,
      }),
    ).toHaveAttribute("href", "/pages/buys");
    expect(
      within(list).getByRole("link", { name: /Has buyer.*Order.*Customer/ }),
    ).toHaveAttribute("href", "/pages/buyer");
    expect(
      within(list).getByRole("link", { name: /Refers.*Customer.*Customer/ }),
    ).toHaveAttribute("href", "/pages/refers");
    links[0].focus();
    expect(links[0]).toHaveFocus();
  });

  it("shows a safe endpoint notice even if an unavailable relationship is the only knowledge", async () => {
    renderGraph({
      domains: {
        ...financeRpc.domains,
        listDomainAssets: () => ({ assets: [] }),
      },
      snippets: { listSnippets: () => ({ snippets: [] }) },
      pages: {
        listPages: () => ({
          pages: [
            {
              name: "pages/r",
              displayName: "Needs endpoints",
              pageType: "RELATIONSHIP",
              origin: "pages/private-a",
              destination: "pages/private-b",
            },
          ],
        }),
        listPageAssetLinks: () => ({ assetLinks: [] }),
      },
    });
    expect(
      await screen.findByText(/1 relationship cannot be drawn/),
    ).toBeInTheDocument();
    expect(screen.queryByText(/private-a|private-b/)).not.toBeInTheDocument();
  });
});

it("does not read admin-only snippets in the domain graph", async () => {
  const listSnippets = vi.fn(() => ({ snippets: [] }));
  renderWithProviders(<DomainGraph domainId="finance" />, {
    rpc: { ...financeRpc, snippets: { listSnippets } },
  });
  await screen.findByRole("heading", { name: "Graph" });
  expect(listSnippets).not.toHaveBeenCalled();
});

it("draws tables inherited from a tagged schema and their page links", async () => {
  const calls: string[] = [];
  const rpc: RpcHandlers = {
    domains: {
      getDomain: () => ({
        domain: {
          name: "domains/finance",
          domainId: "finance",
          tagKey: "finance",
        },
      }),
      listDomainAssets: () => ({
        assets: [{ securableType: "schema", fullName: "acme.sales" }],
      }),
    },
    tables: {
      listTables: (request) => {
        calls.push(`tables:${request.page?.pageToken ?? ""}`);
        return request.page?.pageToken
          ? { tables: [{ name: "orders", fullName: "acme.sales.orders" }] }
          : { tables: [], page: { nextPageToken: "next" } };
      },
    },
    views: {
      listViews: () => ({
        views: [{ name: "metrics", fullName: "acme.sales.metrics" }],
      }),
    },
    pages: {
      listPages: () => ({
        pages: [{ name: "pages/policy", displayName: "Policy" }],
      }),
      listPageAssetLinks: (request) => ({
        assetLinks:
          request.category === "RELATED_ASSETS"
            ? [
                {
                  name: "links/l",
                  assetType: "ASSET_TYPE_UC_TABLE",
                  assetId: "acme.sales.orders",
                },
              ]
            : [],
      }),
    },
  };
  renderGraph(rpc);
  expect(
    await screen.findByRole("button", { name: "Table acme.sales.orders" }),
  ).toBeInTheDocument();
  expect(
    screen.getByRole("button", { name: "Table acme.sales.metrics" }),
  ).toBeInTheDocument();
  await userEvent.click(
    screen.getByRole("button", { name: "Table acme.sales.orders" }),
  );
  const card = screen.getByTestId("selection-card");
  expect(within(card).getByText("Asset links").nextSibling).toHaveTextContent(
    "1",
  );
  expect(calls).toEqual(["tables:", "tables:next"]);
  await userEvent.click(
    screen.getByRole("button", { name: "Table acme.sales.metrics" }),
  );
  expect(
    within(screen.getByTestId("selection-card")).getByRole("link", {
      name: "Open",
    }),
  ).toHaveAttribute("href", "/catalog/acme/sales/member/metrics");
});

it("expands a tagged catalog through paged schema lists", async () => {
  const schemaTokens: string[] = [];
  renderGraph({
    domains: {
      getDomain: () => ({
        domain: {
          name: "domains/finance",
          domainId: "finance",
          tagKey: "finance",
        },
      }),
      listDomainAssets: () => ({
        assets: [{ securableType: "catalog", fullName: "acme" }],
      }),
    },
    schemas: {
      listSchemas: (request) => {
        schemaTokens.push(request.page?.pageToken ?? "");
        return request.page?.pageToken
          ? { schemas: [{ name: "sales", fullName: "acme.sales" }] }
          : { schemas: [], page: { nextPageToken: "next" } };
      },
    },
    tables: {
      listTables: () => ({
        tables: [{ name: "customers", fullName: "acme.sales.customers" }],
      }),
    },
    views: { listViews: () => ({ views: [] }) },
    pages: { listPages: () => ({ pages: [] }) },
  });
  expect(
    await screen.findByRole("button", { name: "Table acme.sales.customers" }),
  ).toBeInTheDocument();
  expect(schemaTokens).toEqual(["", "next"]);
});

it("limits the complete graph to 120 nodes and reports truncation", async () => {
  const { container } = renderGraph({
    domains: {
      getDomain: () => ({
        domain: {
          name: "domains/finance",
          domainId: "finance",
          tagKey: "finance",
        },
      }),
      listDomainAssets: () => ({
        assets: Array.from({ length: 125 }, (_, i) => ({
          securableType: "table",
          fullName: `acme.sales.t${i}`,
        })),
      }),
    },
    pages: { listPages: () => ({ pages: [] }) },
  });
  expect(await screen.findByRole("status")).toHaveTextContent(
    "Showing first 120 graph nodes.",
  );
  expect(container.querySelectorAll("[data-node-id]")).toHaveLength(120);
});

it("shows a readable error when inherited table expansion fails", async () => {
  renderGraph({
    domains: {
      getDomain: () => ({
        domain: {
          name: "domains/finance",
          domainId: "finance",
          tagKey: "finance",
        },
      }),
      listDomainAssets: () => ({
        assets: [{ securableType: "schema", fullName: "acme.sales" }],
      }),
    },
    tables: {
      listTables: () => {
        throw new ConnectError("Tables unavailable", Code.Unavailable);
      },
    },
    pages: { listPages: () => ({ pages: [] }) },
  });
  expect(await screen.findByRole("alert")).toHaveTextContent(
    "Tables unavailable",
  );
});

it("reports when the graph reaches its 120-node cap exactly", async () => {
  renderGraph({
    domains: {
      getDomain: () => ({
        domain: {
          name: "domains/finance",
          domainId: "finance",
          tagKey: "finance",
        },
      }),
      listDomainAssets: () => ({
        assets: Array.from({ length: 119 }, (_, i) => ({
          securableType: "table",
          fullName: `acme.sales.t${i}`,
        })),
      }),
    },
    pages: { listPages: () => ({ pages: [] }) },
  });
  expect(await screen.findByRole("status")).toHaveTextContent(
    "Showing first 120 graph nodes.",
  );
});

it("stops inherited table pagination once the graph budget is full", async () => {
  const tokens: string[] = [];
  const views = vi.fn(() => ({ views: [] }));
  renderGraph({
    domains: {
      getDomain: () => ({
        domain: {
          name: "domains/finance",
          domainId: "finance",
          tagKey: "finance",
        },
      }),
      listDomainAssets: () => ({
        assets: [{ securableType: "schema", fullName: "acme.sales" }],
      }),
    },
    tables: {
      listTables: (request) => {
        const token = request.page?.pageToken ?? "";
        tokens.push(token);
        const batch = token === "" ? 0 : token === "p1" ? 1 : 2;
        return {
          tables: Array.from({ length: 50 }, (_, i) => ({
            name: `t${batch * 50 + i}`,
            fullName: `acme.sales.t${batch * 50 + i}`,
          })),
          page: {
            nextPageToken: batch === 0 ? "p1" : batch === 1 ? "p2" : "p3",
          },
        };
      },
    },
    views: { listViews: views },
    pages: { listPages: () => ({ pages: [] }) },
  });
  expect(await screen.findByRole("status")).toHaveTextContent(
    "Showing first 120 graph nodes.",
  );
  expect(tokens).toEqual(["", "p1", "p2"]);
  expect(views).not.toHaveBeenCalled();
});

it("does not spend the table budget on relationship pages drawn as edges", async () => {
  renderGraph({
    domains: {
      getDomain: () => ({
        domain: {
          name: "domains/finance",
          domainId: "finance",
          tagKey: "finance",
        },
      }),
      listDomainAssets: () => ({
        assets: [{ securableType: "schema", fullName: "acme.sales" }],
      }),
    },
    tables: {
      listTables: () => ({
        tables: [{ name: "orders", fullName: "acme.sales.orders" }],
      }),
    },
    views: { listViews: () => ({ views: [] }) },
    pages: {
      listPages: () => ({
        pages: [
          { name: "pages/a", displayName: "A", pageType: "CLASS" },
          { name: "pages/b", displayName: "B", pageType: "CLASS" },
          ...Array.from({ length: 118 }, (_, i) => ({
            name: `pages/r${i}`,
            displayName: `R${i}`,
            pageType: "RELATIONSHIP",
            origin: "pages/a",
            destination: "pages/b",
          })),
        ],
      }),
      listPageAssetLinks: () => ({ assetLinks: [] }),
    },
  });
  expect(
    await screen.findByRole("button", { name: "Table acme.sales.orders" }),
  ).toBeInTheDocument();
  expect(
    within(screen.getByRole("region", { name: "Relationships" })).getByRole(
      "link",
      { name: "R117 · A → B" },
    ),
  ).toBeInTheDocument();
});

it("continues past empty tagged schemas to discover later tables", async () => {
  const scopes: string[] = [];
  renderGraph({
    domains: {
      getDomain: () => ({
        domain: {
          name: "domains/finance",
          domainId: "finance",
          tagKey: "finance",
        },
      }),
      listDomainAssets: () => ({
        assets: ["empty_one", "empty_two", "sales"].map((name) => ({
          securableType: "schema",
          fullName: `acme.${name}`,
        })),
      }),
    },
    tables: {
      listTables: (request) => {
        const name = request.schema?.name ?? "";
        scopes.push(name);
        return {
          tables:
            name === "sales"
              ? [{ name: "orders", fullName: "acme.sales.orders" }]
              : [],
        };
      },
    },
    views: { listViews: () => ({ views: [] }) },
    pages: { listPages: () => ({ pages: [] }) },
  });
  expect(
    await screen.findByRole("button", { name: "Table acme.sales.orders" }),
  ).toBeInTheDocument();
  expect(scopes).toEqual(["empty_one", "empty_two", "sales"]);
});

it("stops graph list requests at 200 and explains the request limit", async () => {
  let calls = 0;
  renderGraph({
    domains: {
      getDomain: () => ({
        domain: {
          name: "domains/finance",
          domainId: "finance",
          tagKey: "finance",
        },
      }),
      listDomainAssets: () => ({
        assets: [{ securableType: "catalog", fullName: "acme" }],
      }),
    },
    schemas: {
      listSchemas: () => {
        calls++;
        return {
          schemas: Array.from({ length: 101 }, (_, i) => ({
            name: `s${i}`,
            fullName: `acme.s${i}`,
          })),
        };
      },
    },
    tables: {
      listTables: () => {
        calls++;
        return { tables: [] };
      },
    },
    views: {
      listViews: () => {
        calls++;
        return { views: [] };
      },
    },
    pages: { listPages: () => ({ pages: [] }) },
  });
  const notice = await screen.findByRole("status", {}, { timeout: 5000 });
  expect(notice).toHaveTextContent(/showing first 1 graph node/i);
  expect(notice).toHaveTextContent(/list request limit reached/i);
  expect(calls).toBe(200);
});

it("retains table rows already read when the request budget ends mid-page", async () => {
  let calls = 0;
  renderGraph({
    domains: {
      getDomain: () => ({
        domain: {
          name: "domains/finance",
          domainId: "finance",
          tagKey: "finance",
        },
      }),
      listDomainAssets: () => ({
        assets: [
          ...Array.from({ length: 99 }, (_, i) => ({
            securableType: "schema",
            fullName: `acme.s${i}`,
          })),
          { securableType: "schema", fullName: "acme.sales" },
        ],
      }),
    },
    tables: {
      listTables: (request) => {
        calls++;
        if (request.schema?.name !== "sales") return { tables: [] };
        const name = request.page?.pageToken ? "customers" : "orders";
        return {
          tables: [{ name, fullName: `acme.sales.${name}` }],
          page: { nextPageToken: name === "orders" ? "next" : "another" },
        };
      },
    },
    views: {
      listViews: () => {
        calls++;
        return { views: [] };
      },
    },
    pages: { listPages: () => ({ pages: [] }) },
  });
  expect(
    await screen.findByRole("button", { name: "Table acme.sales.orders" }),
  ).toBeInTheDocument();
  expect(
    screen.getByRole("button", { name: "Table acme.sales.customers" }),
  ).toBeInTheDocument();
  expect(screen.getByRole("status")).toHaveTextContent(
    /list request limit reached/i,
  );
  expect(calls).toBe(200);
});

it("does not expand tagged parents once page nodes fill the graph", async () => {
  const listTables = vi.fn(() => ({ tables: [] }));
  renderGraph({
    domains: {
      getDomain: () => ({
        domain: {
          name: "domains/finance",
          domainId: "finance",
          tagKey: "finance",
        },
      }),
      listDomainAssets: () => ({
        assets: [{ securableType: "schema", fullName: "acme.sales" }],
      }),
    },
    tables: { listTables },
    pages: {
      listPages: () => ({
        pages: Array.from({ length: 119 }, (_, i) => ({
          name: `pages/p${i}`,
          displayName: `Page ${i}`,
        })),
      }),
      listPageAssetLinks: () => ({ assetLinks: [] }),
    },
  });
  expect(await screen.findByRole("status")).toHaveTextContent(
    "Showing first 120 graph nodes.",
  );
  expect(listTables).not.toHaveBeenCalled();
});
