import { afterEach, describe, expect, it, vi } from "vitest";
import { screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";

vi.mock("@tanstack/react-router", () => import("@/test/tanstack-router-mock"));

const { logout, toastError } = vi.hoisted(() => ({
  logout: vi.fn(async () => {}),
  toastError: vi.fn(),
}));
vi.mock("sonner", async (importOriginal) => {
  const actual = await importOriginal<typeof import("sonner")>();
  return { ...actual, toast: { ...actual.toast, error: toastError } };
});
vi.mock("@/context/auth-context", () => ({
  useAuth: () => ({
    authEnabled: true,
    loading: false,
    currentUser: { displayName: "Ada", emails: [{ value: "ada@x.io" }] },
    hasAccessToken: false,
    loginWithToken: vi.fn(),
    signInWithAccessToken: vi.fn(),
    logout,
  }),
}));

import Layout from "@/components/Layout";
import { TableType } from "@/gen/uc/v1/table_pb";
import { renderWithProviders } from "@/test/providers";
import { setParams } from "@/test/tanstack-router-mock";

afterEach(() => setParams({}));

const emptyCatalogs = {
  catalogs: { listCatalogs: () => ({ catalogs: [] }) },
};

describe("Layout", () => {
  it("renders the chrome, auth badge, and children", async () => {
    renderWithProviders(
      <Layout>
        <div>page content</div>
      </Layout>,
      { rpc: emptyCatalogs },
    );
    expect(
      screen.getByRole("img", { name: "Unity Catalog" }),
    ).toBeInTheDocument();
    expect(screen.getByText("authenticated")).toBeInTheDocument();
    expect(screen.getByText("page content")).toBeInTheDocument();
    // CatalogTree mounted inside the sidebar.
    await waitFor(() =>
      expect(screen.getByText("No catalogs.")).toBeInTheDocument(),
    );
  });

  it("logs out from the sidebar button", async () => {
    renderWithProviders(<Layout>x</Layout>, { rpc: emptyCatalogs });
    await userEvent.click(screen.getByRole("button", { name: /^Log out$/ }));
    expect(logout).toHaveBeenCalled();
  });

  it("tells the user when Unity Catalog does not end the session", async () => {
    logout.mockRejectedValueOnce(new Error("UC request failed (HTTP 500): {}"));
    renderWithProviders(<Layout>x</Layout>, { handler: emptyCatalogs });
    await userEvent.click(screen.getByRole("button", { name: /^Log out$/ }));
    await waitFor(() =>
      expect(toastError).toHaveBeenCalledWith(
        "Sign out failed: UC request failed (HTTP 500): {}",
      ),
    );
  });

  it("collapses the navigation", async () => {
    renderWithProviders(<Layout>x</Layout>, { rpc: emptyCatalogs });
    const toggle = screen.getByRole("button", { name: /Collapse navigation/ });
    await userEvent.click(toggle);
    expect(
      screen.getByRole("button", { name: /Expand navigation/ }),
    ).toBeInTheDocument();
  });

  it("scopes active CatalogTree leaf highlight to catalog and schema", async () => {
    setParams({ catalog: "main", schema: "dev", table: "events" });
    renderWithProviders(<Layout>x</Layout>, {
      rpc: {
        catalogs: { listCatalogs: () => ({ catalogs: [{ name: "main" }] }) },
        schemas: {
          listSchemas: () => ({
            schemas: [
              { catalogName: "main", name: "dev" },
              { catalogName: "main", name: "prod" },
            ],
          }),
        },
        tables: {
          listTables: ({ schema }) => ({
            tables: [
              {
                catalogName: schema?.catalogName ?? "main",
                schemaName: schema?.name ?? "",
                name: "events",
                tableType: TableType.MANAGED,
              },
            ],
          }),
        },
      },
    });

    const prodLink = await screen.findByRole("link", { name: "prod" });
    await userEvent.click(
      within(prodLink.parentElement!).getByRole("button", { name: "Expand" }),
    );

    await waitFor(() => {
      expect(screen.getAllByRole("link", { name: "events" })).toHaveLength(2);
    });

    const eventsLinks = screen.getAllByRole("link", { name: "events" });
    const devEvents = eventsLinks.find(
      (link) => link.getAttribute("href") === "/catalog/main/dev/table/events",
    );
    const prodEvents = eventsLinks.find(
      (link) => link.getAttribute("href") === "/catalog/main/prod/table/events",
    );

    expect(devEvents).toHaveClass("bg-accent");
    expect(prodEvents).not.toHaveClass("bg-accent");
  });
});
