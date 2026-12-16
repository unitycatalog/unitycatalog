import { describe, expect, it, vi } from "vitest";
import { screen } from "@testing-library/react";
import {
  createMemoryHistory,
  createRootRoute,
  createRoute,
  createRouter,
  Outlet,
  RouterProvider,
} from "@tanstack/react-router";
import { renderWithProviders } from "@/test/providers";
import Layout from "@/components/Layout";

vi.mock("@/context/auth-context", () => ({
  useAuth: () => ({
    authEnabled: false,
    hasAccessToken: false,
    currentUser: null,
    logout: vi.fn(),
  }),
}));

const root = createRootRoute({
  component: () => (
    <Layout>
      <Outlet />
    </Layout>
  ),
});
const routes = ["/domains", "/domains/$domain", "/pages/$page"].map((path) =>
  createRoute({
    getParentRoute: () => root,
    path,
    component: () => <div>Page content</div>,
  }),
);

describe("knowledge navigation with the router", () => {
  it.each([
    ["/domains", "Domains"],
    ["/domains/example", "Domains"],
    ["/pages/example?state=ARCHIVED", "Pages"],
  ])("marks %s active by path", async (url, label) => {
    const router = createRouter({
      routeTree: root.addChildren(routes),
      history: createMemoryHistory({ initialEntries: [url] }),
    });
    renderWithProviders(<RouterProvider router={router} />, {
      rpc: { catalogs: { listCatalogs: () => ({ catalogs: [] }) } },
    });
    expect(await screen.findByRole("link", { name: label })).toHaveClass(
      "bg-accent",
      "font-medium",
    );
  });
});
