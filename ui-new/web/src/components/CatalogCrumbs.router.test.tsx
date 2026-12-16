import { describe, expect, it } from "vitest";
import { screen, within } from "@testing-library/react";
import {
  createMemoryHistory,
  createRootRoute,
  createRoute,
  createRouter,
  RouterProvider,
} from "@tanstack/react-router";
import { renderWithProviders } from "@/test/providers";
import CatalogCrumbs from "@/components/CatalogCrumbs";

const cases = [
  {
    path: "/domains/$domain",
    url: "/domains/finance",
    ui: (
      <CatalogCrumbs
        root={{ label: "Domains", to: "/domains" }}
        leaf="finance"
      />
    ),
    parents: ["Domains"],
    leaf: "finance",
  },
  {
    path: "/catalog/$catalog/$schema/table/$table",
    url: "/catalog/main/default/table/orders",
    ui: <CatalogCrumbs catalog="main" schema="default" leaf="orders" />,
    parents: ["Catalog", "main", "default"],
    leaf: "orders",
  },
  {
    // A catalog page passes no ancestor levels: the trail ends at its name.
    path: "/catalog/$catalog",
    url: "/catalog/acme",
    ui: <CatalogCrumbs leaf="acme" />,
    parents: ["Catalog"],
    leaf: "acme",
  },
  {
    // A schema page passes only the catalog above it.
    path: "/catalog/$catalog/$schema",
    url: "/catalog/acme/sales",
    ui: <CatalogCrumbs catalog="acme" leaf="sales" />,
    parents: ["Catalog", "acme"],
    leaf: "sales",
  },
  {
    path: "/pages/$page",
    url: "/pages/travel",
    ui: (
      <CatalogCrumbs
        root={{ label: "Pages", to: "/pages" }}
        leaf="Travel policy"
      />
    ),
    parents: ["Pages"],
    leaf: "Travel policy",
  },
];

describe("breadcrumb links with the router", () => {
  it.each(cases)(
    "marks only the leaf current on $url",
    async ({ path, url, ui, parents, leaf }) => {
      const root = createRootRoute();
      const route = createRoute({
        getParentRoute: () => root,
        path,
        component: () => ui,
      });
      const router = createRouter({
        routeTree: root.addChildren([route]),
        history: createMemoryHistory({ initialEntries: [url] }),
      });
      renderWithProviders(<RouterProvider router={router} />);
      const breadcrumb = await screen.findByRole("navigation", {
        name: "breadcrumb",
      });
      for (const parent of parents)
        expect(
          within(breadcrumb).getByRole("link", { name: parent }),
        ).not.toHaveAttribute("aria-current");
      expect(
        within(breadcrumb).getByRole("link", { name: leaf }),
      ).toHaveAttribute("aria-current", "page");
      expect(breadcrumb.querySelectorAll('[aria-current="page"]')).toHaveLength(
        1,
      );
    },
  );
});

it("links a parent crumb between root and leaf", async () => {
  const root = createRootRoute();
  const route = createRoute({
    getParentRoute: () => root,
    path: "/domains/$domain/graph",
    component: () => (
      <CatalogCrumbs
        root={{ label: "Domains", to: "/domains" }}
        parent={{
          label: "finance",
          to: "/domains/$domain",
          params: { domain: "finance" },
        }}
        leaf="Graph"
      />
    ),
  });
  const router = createRouter({
    routeTree: root.addChildren([route]),
    history: createMemoryHistory({
      initialEntries: ["/domains/finance/graph"],
    }),
  });
  renderWithProviders(<RouterProvider router={router} />);
  const breadcrumb = await screen.findByRole("navigation", {
    name: "breadcrumb",
  });
  expect(
    within(breadcrumb)
      .getAllByRole("listitem")
      .map((item) => item.textContent),
  ).toEqual(["Domains", "finance", "Graph"]);
  expect(
    within(breadcrumb).getByRole("link", { name: "finance" }),
  ).toHaveAttribute("href", "/domains/finance");
  // Only the leaf marks the current page.
  expect(
    within(breadcrumb).getByRole("link", { name: "Graph" }),
  ).toHaveAttribute("aria-current", "page");
  expect(breadcrumb.querySelectorAll('[aria-current="page"]')).toHaveLength(1);
});

it("keeps both crumbs when a table is named like its schema", async () => {
  const root = createRootRoute();
  const route = createRoute({
    getParentRoute: () => root,
    path: "/catalog/$catalog/$schema/table/$table",
    component: () => (
      <CatalogCrumbs catalog="acme" schema="sales" leaf="sales" />
    ),
  });
  const router = createRouter({
    routeTree: root.addChildren([route]),
    history: createMemoryHistory({
      initialEntries: ["/catalog/acme/sales/table/sales"],
    }),
  });
  renderWithProviders(<RouterProvider router={router} />);
  const breadcrumb = await screen.findByRole("navigation", {
    name: "breadcrumb",
  });
  expect(
    within(breadcrumb)
      .getAllByRole("listitem")
      .map((item) => item.textContent),
  ).toEqual(["Catalog", "acme", "sales", "sales"]);
  // Both crumbs read "sales": the schema links, the leaf is the current page.
  const salesCrumbs = within(breadcrumb).getAllByRole("link", {
    name: "sales",
  });
  expect(salesCrumbs).toHaveLength(2);
  expect(salesCrumbs[0].tagName).toBe("A");
  expect(salesCrumbs[0]).toHaveAttribute("href", "/catalog/acme/sales");
  expect(salesCrumbs[0]).not.toHaveAttribute("aria-current");
  expect(salesCrumbs[1]).toHaveAttribute("aria-current", "page");
  expect(salesCrumbs[1].tagName).toBe("SPAN");
  expect(breadcrumb.querySelectorAll('[aria-current="page"]')).toHaveLength(1);
});
