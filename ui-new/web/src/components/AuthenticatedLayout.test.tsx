import {
  afterEach,
  beforeEach,
  describe,
  expect,
  it,
  vi,
  type Mock,
} from "vitest";
import { cleanup, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { Code, ConnectError } from "@connectrpc/connect";

vi.mock("@tanstack/react-router", () => import("@/test/tanstack-router-mock"));
vi.mock("@/components/Layout", () => ({
  default: ({ children }: { children: React.ReactNode }) => (
    <div data-testid="app-shell">{children}</div>
  ),
}));
vi.mock("@/lib/transport", () => ({ proxyClient: { call: vi.fn() } }));

import AuthenticatedLayout from "@/components/AuthenticatedLayout";
import { AuthProvider } from "@/context/auth-context";
import CatalogsList from "@/pages/CatalogsList";
import { clearToken, getToken, setToken } from "@/lib/session";
import { proxyClient } from "@/lib/transport";
import { renderWithProviders, type RpcHandlers } from "@/test/providers";

const call = proxyClient.call as unknown as Mock;
const ME = "/api/1.0/unity-control/scim2/Me";
const catalogs: RpcHandlers = {
  catalogs: {
    listCatalogs: () => ({ catalogs: [{ name: "demo" }] }),
  },
};

function renderPage(rpc: RpcHandlers = catalogs) {
  return renderWithProviders(
    <AuthProvider>
      <AuthenticatedLayout>
        <CatalogsList />
      </AuthenticatedLayout>
    </AuthProvider>,
    { rpc },
  );
}

beforeEach(() => {
  clearToken();
  call.mockReset();
  vi.stubGlobal(
    "fetch",
    vi.fn().mockResolvedValue({
      ok: true,
      json: async () => ({ authEnabled: true }),
    }),
  );
});

afterEach(() => {
  cleanup();
  clearToken();
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

describe("AuthenticatedLayout current-user failures", () => {
  it("keeps the session on a network error and loads the page after retry", async () => {
    setToken("valid-token");
    let serverAvailable = false;
    const paths: string[] = [];
    let pageReads = 0;
    call.mockImplementation(async (request: { path: string }) => {
      paths.push(request.path);
      if (request.path === ME) {
        if (!serverAvailable) throw new TypeError("Failed to fetch");
        return {
          httpStatus: 200,
          ok: true,
          body: JSON.stringify({ displayName: "Ada" }),
        };
      }
      throw new Error(`Unexpected request: ${request.path}`);
    });
    const render = renderPage({
      catalogs: {
        listCatalogs: () => {
          pageReads++;
          return { catalogs: [{ name: "demo" }] };
        },
      },
    });

    expect(await screen.findByRole("alert")).toHaveTextContent(
      "Unity Catalog server is unavailable",
    );
    expect(
      screen.getByRole("button", { name: "Try again" }),
    ).toBeInTheDocument();
    expect(screen.getByTestId("app-shell")).toBeInTheDocument();
    expect(screen.queryByRole("heading", { name: "Catalogs" })).toBeNull();
    expect(paths).toEqual([ME]);
    expect(pageReads).toBe(0);
    expect(getToken()).toBe("valid-token");

    serverAvailable = true;
    await userEvent.click(screen.getByRole("button", { name: "Try again" }));

    expect(await screen.findByText("demo")).toBeInTheDocument();
    await waitFor(() => expect(pageReads).toBe(1));
    expect(paths).toEqual([ME, ME]);
    expect(getToken()).toBe("valid-token");
    expect(
      render.container.querySelector('[data-testid="navigate"]'),
    ).toBeNull();
  });

  it("normalizes ordinary network errors from /Me as unavailable", async () => {
    setToken("valid-token");
    call.mockRejectedValue(new Error("connection closed"));

    renderPage();

    expect(await screen.findByRole("alert")).toHaveTextContent(
      "Unity Catalog server is unavailable",
    );
    expect(screen.getByTestId("app-shell")).toBeInTheDocument();
    expect(screen.queryByTestId("navigate")).toBeNull();
    expect(getToken()).toBe("valid-token");
  });

  it("keeps the session for an Unavailable Connect error from /Me", async () => {
    setToken("valid-token");
    call.mockRejectedValue(
      new ConnectError("connection refused", Code.Unavailable),
    );

    renderPage();

    expect(await screen.findByRole("alert")).toHaveTextContent(
      "Unity Catalog server is unavailable",
    );
    expect(screen.getByTestId("app-shell")).toBeInTheDocument();
    expect(screen.queryByTestId("navigate")).toBeNull();
    expect(getToken()).toBe("valid-token");
  });

  it.each([500, 503])(
    "keeps the session for HTTP %i from /Me",
    async (status) => {
      setToken("valid-token");
      call.mockResolvedValue({ httpStatus: status, ok: false, body: "" });

      renderPage();

      expect(await screen.findByRole("alert")).toHaveTextContent(
        "Unity Catalog server is unavailable",
      );
      expect(screen.getByTestId("app-shell")).toBeInTheDocument();
      expect(screen.queryByTestId("navigate")).toBeNull();
      expect(getToken()).toBe("valid-token");
    },
  );

  it("does not redirect when /Me succeeds without a current user", async () => {
    setToken("valid-token");
    call.mockResolvedValue({ httpStatus: 200, ok: true, body: "" });

    renderPage();

    expect(await screen.findByRole("alert")).toHaveTextContent(
      "Could not verify the current user.",
    );
    expect(screen.getByTestId("app-shell")).toBeInTheDocument();
    expect(screen.queryByTestId("navigate")).toBeNull();
    expect(getToken()).toBe("valid-token");
  });

  it.each([
    [401, Code.Unauthenticated],
    [403, Code.PermissionDenied],
  ] as const)(
    "redirects and clears the token on HTTP %i from /Me",
    async (status) => {
      setToken("invalid-token");
      call.mockResolvedValue({ httpStatus: status, ok: false, body: "" });

      renderPage();

      expect(await screen.findByTestId("navigate")).toHaveAttribute(
        "data-to",
        "/login",
      );
      await waitFor(() => expect(getToken()).toBe(""));
    },
  );
});
