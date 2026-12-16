import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";

vi.mock("@tanstack/react-router", () => import("@/test/tanstack-router-mock"));

const { logout, toastError, authState } = vi.hoisted(() => ({
  logout: vi.fn(async () => {}),
  toastError: vi.fn(),
  authState: {
    authEnabled: true,
    hasAccessToken: false,
    currentUser: null as Record<string, unknown> | null,
  },
}));
vi.mock("sonner", async (importOriginal) => {
  const actual = await importOriginal<typeof import("sonner")>();
  return { ...actual, toast: { ...actual.toast, error: toastError } };
});
vi.mock("@/context/auth-context", () => ({
  useAuth: () => ({
    authEnabled: authState.authEnabled,
    loading: false,
    currentUser: authState.currentUser,
    hasAccessToken: authState.hasAccessToken,
    loginWithToken: vi.fn(),
    signInWithAccessToken: vi.fn(),
    logout,
  }),
}));

import Layout from "@/components/Layout";
import AdminGate from "@/components/AdminGate";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import { renderWithProviders } from "@/test/providers";

const ada = { displayName: "Ada", emails: [{ value: "ada@x.io" }] };

beforeEach(() => {
  authState.authEnabled = true;
  authState.hasAccessToken = false;
  authState.currentUser = ada;
  logout.mockClear();
});

afterEach(() => vi.restoreAllMocks());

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

  it("contains native selects in the scroll area without containing their popups", async () => {
    renderWithProviders(
      <Layout>
        <form>
          <Select name="kind" defaultValue="first">
            <SelectTrigger aria-label="Kind">
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              <SelectItem value="first">First</SelectItem>
              <SelectItem value="second">Second</SelectItem>
            </SelectContent>
          </Select>
        </form>
      </Layout>,
      { rpc: emptyCatalogs },
    );
    const main = screen.getByRole("main");
    const nativeSelect = main.querySelector('select[aria-hidden="true"]');
    expect(nativeSelect).toBeInTheDocument();
    expect(nativeSelect).toHaveStyle({ position: "absolute" });

    await userEvent.click(screen.getByRole("combobox", { name: "Kind" }));
    const listbox = await screen.findByRole("listbox");
    expect(document.body).toContainElement(listbox);
    expect(main).not.toContainElement(listbox);
    await userEvent.click(screen.getByRole("option", { name: "Second" }));
    expect(nativeSelect).toHaveValue("second");

    expect(main).toHaveClass("relative", "overflow-auto");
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

  it("links the knowledge navigation to the domains list", async () => {
    renderWithProviders(<Layout>x</Layout>, { rpc: emptyCatalogs });
    expect(screen.getByText("Knowledge")).toBeInTheDocument();
    expect(screen.getByRole("link", { name: "Domains" })).toHaveAttribute(
      "href",
      "/domains",
    );
  });

  it("links the search navigation to its screen", async () => {
    renderWithProviders(<Layout>x</Layout>, { rpc: emptyCatalogs });
    expect(screen.getByRole("link", { name: "Search" })).toHaveAttribute(
      "href",
      "/search",
    );
  });

  it("links Pages to the draft review queue", () => {
    renderWithProviders(<Layout>x</Layout>, { rpc: emptyCatalogs });
    expect(screen.getByRole("link", { name: "Pages" })).toHaveAttribute(
      "href",
      "/pages?state=DRAFT",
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

  it("shows the signed-in user for a pasted token while auth is disabled", async () => {
    authState.authEnabled = false;
    authState.hasAccessToken = true;
    renderWithProviders(
      <Layout>
        <div>page content</div>
      </Layout>,
      { rpc: emptyCatalogs },
    );
    expect(screen.getByText("authenticated")).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Account" }));
    expect(await screen.findByText("Ada")).toBeInTheDocument();
    expect(screen.getByText("ada@x.io")).toBeInTheDocument();
    expect(screen.getByRole("menuitem", { name: /Log out/ })).toBeEnabled();
  });

  it("logs out from the sidebar for a pasted token while auth is disabled", async () => {
    authState.authEnabled = false;
    authState.hasAccessToken = true;
    vi.spyOn(window, "confirm").mockReturnValueOnce(true);
    renderWithProviders(<Layout>x</Layout>, { rpc: emptyCatalogs });
    await userEvent.click(screen.getByRole("button", { name: /^Log out$/ }));
    expect(logout).toHaveBeenCalled();
  });

  it("stays anonymous with auth disabled and no token", () => {
    authState.authEnabled = false;
    authState.currentUser = null;
    renderWithProviders(<Layout>x</Layout>, { rpc: emptyCatalogs });
    expect(
      screen.queryByRole("button", { name: "Account" }),
    ).not.toBeInTheDocument();
    expect(screen.queryByText("authenticated")).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: /^Log out$/ })).toBeNull();
  });
});

it("highlights the active knowledge navigation link on detail routes", () => {
  window.history.pushState({}, "", "/domains/example");
  try {
    renderWithProviders(<Layout>x</Layout>, { rpc: emptyCatalogs });
    expect(screen.getByRole("link", { name: "Domains" })).toHaveClass(
      "bg-accent",
      "font-medium",
    );
    expect(screen.getByRole("link", { name: "Search" })).not.toHaveClass(
      "bg-accent",
    );
  } finally {
    window.history.pushState({}, "", "/");
  }
});

it("does not expose admin-only snippet or source navigation", async () => {
  const { Code, ConnectError } = await import("@connectrpc/connect");
  renderWithProviders(
    <Layout>
      <AdminGate subject="snippets">Admin content</AdminGate>
    </Layout>,
    {
      rpc: {
        ...emptyCatalogs,
        snippets: {
          listSnippets: () => {
            throw new ConnectError("Denied", Code.PermissionDenied);
          },
        },
      },
    },
  );
  await screen.findByText("Only metastore admins can view snippets");
  expect(
    screen.queryByRole("link", { name: "Snippets" }),
  ).not.toBeInTheDocument();
  expect(
    screen.queryByRole("link", { name: "Sources" }),
  ).not.toBeInTheDocument();
});

it("shows admin navigation after the one-item snippet probe succeeds", async () => {
  const probe = vi.fn(() => ({ snippets: [] }));
  renderWithProviders(<Layout>x</Layout>, {
    rpc: { ...emptyCatalogs, snippets: { listSnippets: probe } },
  });
  expect(await screen.findByRole("link", { name: "Snippets" })).toHaveAttribute(
    "href",
    "/snippets",
  );
  expect(screen.getByRole("link", { name: "Sources" })).toHaveAttribute(
    "href",
    "/sources",
  );
  expect(probe).toHaveBeenCalledWith(
    expect.objectContaining({
      page: expect.objectContaining({ maxResults: 1 }),
    }),
    expect.anything(),
  );
});

it("keeps admin navigation hidden after the probe returns permission denied", async () => {
  const { Code, ConnectError } = await import("@connectrpc/connect");
  const probe = vi.fn(() => {
    throw new ConnectError("Denied", Code.PermissionDenied);
  });
  renderWithProviders(<Layout>x</Layout>, {
    rpc: { ...emptyCatalogs, snippets: { listSnippets: probe } },
  });
  await waitFor(() => expect(probe).toHaveBeenCalledTimes(1));
  expect(
    screen.queryByRole("link", { name: "Snippets" }),
  ).not.toBeInTheDocument();
  expect(
    screen.queryByRole("link", { name: "Sources" }),
  ).not.toBeInTheDocument();
});

it("offers retry instead of treating a failed probe as non-admin", async () => {
  const { Code, ConnectError } = await import("@connectrpc/connect");
  const probe = vi
    .fn()
    .mockImplementationOnce(() => {
      throw new ConnectError("Unavailable", Code.Unavailable);
    })
    .mockReturnValue({ snippets: [] });
  renderWithProviders(<Layout>x</Layout>, {
    rpc: { ...emptyCatalogs, snippets: { listSnippets: probe } },
  });
  expect(await screen.findByRole("alert")).toHaveTextContent(
    "Unable to verify admin access",
  );
  await userEvent.click(
    screen.getByRole("button", { name: "Retry admin access" }),
  );
  expect(
    await screen.findByRole("link", { name: "Snippets" }),
  ).toBeInTheDocument();
});

it("shares one admin probe between navigation and a gated view", async () => {
  const probe = vi.fn(() => ({ snippets: [] }));
  renderWithProviders(
    <Layout>
      <AdminGate subject="snippets">
        <p>Admin content</p>
      </AdminGate>
    </Layout>,
    {
      rpc: { ...emptyCatalogs, snippets: { listSnippets: probe } },
    },
  );
  await screen.findByText("Admin content");
  await screen.findByRole("link", { name: "Snippets" });
  expect(probe).toHaveBeenCalledTimes(1);
});
