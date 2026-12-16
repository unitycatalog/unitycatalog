import { describe, expect, it, vi } from "vitest";
import { screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { Code, ConnectError } from "@connectrpc/connect";

vi.mock("@tanstack/react-router", () => import("@/test/tanstack-router-mock"));

import { renderWithProviders, type RpcHandlers } from "@/test/providers";
import { TableType } from "@/gen/uc/v1/table_pb";
import TableDetails from "@/pages/TableDetails";
import FunctionDetails from "@/pages/FunctionDetails";

const tableRpc: RpcHandlers = {
  tables: {
    getTable: () => ({
      table: {
        catalogName: "main",
        schemaName: "default",
        name: "events",
        tableType: TableType.MANAGED,
      },
    }),
  },
};

describe("knowledge tab", () => {
  it("table lists linked published pages without snippets", async () => {
    renderWithProviders(
      <TableDetails catalog="main" schema="default" table="events" />,
      {
        rpc: {
          ...tableRpc,
          pages: {
            listPages: () => ({
              pages: [
                {
                  name: "pages/travel",
                  displayName: "Travel policy",
                  pageType: "CLASS",
                },
              ],
            }),
            listPageAssetLinks: () => ({
              assetLinks: [
                {
                  name: "links/one",
                  assetType: "ASSET_TYPE_UC_TABLE",
                  assetId: "main.default.events",
                },
              ],
            }),
          },
        },
      },
    );
    await userEvent.click(
      await screen.findByRole("tab", { name: "Knowledge" }),
    );
    expect(
      await screen.findByRole("link", { name: "Travel policy" }),
    ).toHaveAttribute("href", "/pages/travel");
    expect(screen.queryByText("Snippets")).not.toBeInTheDocument();
  });

  it("does not offer a function Knowledge tab", async () => {
    renderWithProviders(
      <FunctionDetails catalog="main" schema="default" ucFunction="fn" />,
      {
        rpc: {
          functions: {
            getFunction: () => ({
              function: {
                catalogName: "main",
                schemaName: "default",
                name: "fn",
              },
            }),
          },
        },
      },
    );
    await screen.findByRole("tab", { name: "Overview" });
    expect(
      screen.queryByRole("tab", { name: "Knowledge" }),
    ).not.toBeInTheDocument();
  });
});

it("shows the unfiltered empty state in a table's knowledge tab", async () => {
  renderWithProviders(
    <TableDetails catalog="main" schema="default" table="events" />,
    { rpc: { ...tableRpc, pages: { listPages: () => ({ pages: [] }) } } },
  );
  await userEvent.click(await screen.findByRole("tab", { name: "Knowledge" }));
  expect(await screen.findByText("No pages.")).toBeInTheDocument();
});
