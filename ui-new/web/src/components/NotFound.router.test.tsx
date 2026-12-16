import { describe, expect, it, vi } from "vitest";
import { screen } from "@testing-library/react";
import {
  createMemoryHistory,
  createRouter,
  RouterProvider,
} from "@tanstack/react-router";
import { Route as rootRoute } from "@/routes/__root";
import { createQueryClient } from "@/lib/queryClient";
import { renderWithProviders } from "@/test/providers";

vi.mock("@/context/auth-context", () => ({
  useAuth: () => ({
    authEnabled: false,
    loading: false,
    currentUser: null,
    logout: async () => {},
  }),
}));

describe("unknown routes", () => {
  it("renders the not-found screen inside the app shell", async () => {
    const router = createRouter({
      routeTree: rootRoute,
      context: { queryClient: createQueryClient() },
      history: createMemoryHistory({
        initialEntries: ["/no-such-page"],
      }),
    });

    renderWithProviders(<RouterProvider router={router} />, {
      rpc: { catalogs: { listCatalogs: () => ({ catalogs: [] }) } },
    });

    expect(
      await screen.findByRole("heading", { name: "Page not found" }),
    ).toBeInTheDocument();
    expect(document.body).toHaveTextContent(
      "We couldn't find a page at /no-such-page.",
    );
    expect(
      screen.getByRole("navigation", { name: "Knowledge" }),
    ).toBeInTheDocument();
    expect(
      screen.getByRole("link", { name: "Go to the catalog" }),
    ).toHaveAttribute("href", "/");
  });
});
