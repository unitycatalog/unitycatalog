import { describe, expect, it, vi } from "vitest";
import { act, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { Code, ConnectError } from "@connectrpc/connect";
import { create } from "@bufbuild/protobuf";
import {
  createMemoryHistory,
  createRootRoute,
  createRoute,
  createRouter,
  Outlet,
  RouterProvider,
} from "@tanstack/react-router";
import { DomainAssetSchema } from "@/gen/uc/v1/domain_pb";
import { TableType } from "@/gen/uc/v1/table_pb";
import { renderWithProviders } from "@/test/providers";
import DomainAssets from "@/components/DomainAssets";
import { Route as memberFileRoute } from "@/routes/_authed/catalog/$catalog/$schema/member/$table";

function renderMembers(resolve: () => { tableType: TableType }) {
  const root = createRootRoute({ component: Outlet });
  const domain = createRoute({
    getParentRoute: () => root,
    path: "/domains/finance",
    component: () => (
      <DomainAssets
        assets={[
          create(DomainAssetSchema, {
            securableType: "table",
            fullName: "main.finance.metrics",
          }),
        ]}
      />
    ),
  });
  const member = memberFileRoute.update({
    getParentRoute: () => root,
    id: "/catalog/$catalog/$schema/member/$table",
    path: "/catalog/$catalog/$schema/member/$table",
  } as never);
  const table = createRoute({
    getParentRoute: () => root,
    path: "/catalog/$catalog/$schema/table/$table",
    component: () => <p>Table destination</p>,
  });
  const view = createRoute({
    getParentRoute: () => root,
    path: "/catalog/$catalog/$schema/view/$view",
    component: () => <p>Metric view destination</p>,
  });
  const history = createMemoryHistory({ initialEntries: ["/domains/finance"] });
  const router = createRouter({
    routeTree: root.addChildren([domain, member, table, view]),
    history,
  });
  let calls = 0;
  renderWithProviders(<RouterProvider router={router} />, {
    rpc: {
      tables: {
        resolveTableType: () => {
          calls++;
          return resolve();
        },
      },
    },
  });
  return { history, calls: () => calls };
}

describe("direct table members", () => {
  it.each([
    [
      TableType.METRIC_VIEW,
      "Metric view destination",
      "/catalog/main/finance/view/metrics",
    ],
    [
      TableType.MANAGED,
      "Table destination",
      "/catalog/main/finance/table/metrics",
    ],
    [
      TableType.VIEW,
      "Table destination",
      "/catalog/main/finance/table/metrics",
    ],
  ])(
    "resolves %s on navigation and replaces the intermediate route",
    async (type, destination, path) => {
      const { history, calls } = renderMembers(() => ({ tableType: type }));
      expect(
        await screen.findByRole("link", { name: /metrics/ }),
      ).toBeInTheDocument();
      expect(calls()).toBe(0);
      await userEvent.click(screen.getByRole("link", { name: /metrics/ }));
      expect(await screen.findByText(destination)).toBeInTheDocument();
      expect(history.location.pathname).toBe(path);
      expect(calls()).toBe(1);
      act(() => history.back());
      await waitFor(() =>
        expect(history.location.pathname).toBe("/domains/finance"),
      );
    },
  );

  it("shows a readable lookup failure and retries", async () => {
    let attempts = 0;
    const { history, calls } = renderMembers(() => {
      attempts++;
      if (attempts === 1)
        throw new ConnectError("Table lookup refused", Code.PermissionDenied);
      return { tableType: TableType.METRIC_VIEW };
    });
    await userEvent.click(await screen.findByRole("link", { name: /metrics/ }));
    expect(await screen.findByRole("alert")).toHaveTextContent(
      "Table lookup refused",
    );
    await userEvent.click(screen.getByRole("button", { name: "Try again" }));
    expect(
      await screen.findByText("Metric view destination"),
    ).toBeInTheDocument();
    expect(history.location.pathname).toBe(
      "/catalog/main/finance/view/metrics",
    );
    expect(calls()).toBe(2);
  });
});

it("refreshes a cached type before resolving a later navigation", async () => {
  let type = TableType.MANAGED;
  const { history, calls } = renderMembers(() => ({ tableType: type }));
  await userEvent.click(await screen.findByRole("link", { name: /metrics/ }));
  await screen.findByText("Table destination");
  act(() => history.back());
  await screen.findByRole("link", { name: /metrics/ });
  type = TableType.METRIC_VIEW;
  await userEvent.click(screen.getByRole("link", { name: /metrics/ }));
  expect(
    await screen.findByText("Metric view destination"),
  ).toBeInTheDocument();
  expect(calls()).toBe(2);
});

it("offers browser back alongside retry when a table is not found", async () => {
  const back = vi.spyOn(window.history, "back").mockImplementation(() => {});
  try {
    renderMembers(() => {
      throw new ConnectError("Table not found", Code.NotFound);
    });
    await userEvent.click(await screen.findByRole("link", { name: /metrics/ }));
    expect(await screen.findByRole("alert")).toHaveTextContent(
      "Table not found",
    );
    expect(
      screen.getByRole("button", { name: "Try again" }),
    ).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Back" }));
    expect(back).toHaveBeenCalledOnce();
  } finally {
    back.mockRestore();
  }
});

it("allows retry when the table resource is temporarily missing", async () => {
  let attempts = 0;
  const { calls } = renderMembers(() => {
    attempts++;
    if (attempts === 1)
      throw new ConnectError("Table not found", Code.NotFound);
    return { tableType: TableType.MANAGED };
  });
  await userEvent.click(await screen.findByRole("link", { name: /metrics/ }));
  expect(await screen.findByRole("alert")).toHaveTextContent("Table not found");
  await userEvent.click(screen.getByRole("button", { name: "Try again" }));
  expect(await screen.findByText("Table destination")).toBeInTheDocument();
  expect(calls()).toBe(2);
});
