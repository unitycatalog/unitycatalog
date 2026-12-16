import { describe, expect, it, vi } from "vitest";
import { renderHook, waitFor } from "@testing-library/react";
import { createElement, type ReactNode } from "react";
import { Code, ConnectError } from "@connectrpc/connect";
import {
  Providers,
  makeQueryClient,
  makeTransport,
  renderHookWithProviders,
  type RpcHandlers,
} from "@/test/providers";
import { useMappingColumns } from "@/hooks/mappingColumns";

const table = {
  assetType: "ASSET_TYPE_UC_TABLE",
  assetId: "main.finance.customers",
};
const otherTable = {
  assetType: "ASSET_TYPE_UC_TABLE",
  assetId: "main.finance.orders",
};
const view = {
  assetType: "ASSET_TYPE_UC_TABLE",
  assetId: "main.finance.customer_metrics",
};
const unsupported = {
  assetType: "ASSET_TYPE_FUTURE",
  assetId: "main.finance.other",
};

const tableReply = (names: string[]) => ({
  table: {
    columns: names.map((name) => ({ name, typeText: "STRING" })),
  },
});

function renderColumns(
  mapping: typeof table | undefined,
  rpc: RpcHandlers = {},
) {
  return renderHookWithProviders(() => useMappingColumns(mapping), { rpc });
}

describe("useMappingColumns", () => {
  it("lists the columns of a table mapping", async () => {
    const { result } = renderColumns(table, {
      tables: {
        getTable: () => tableReply(["email", "id"]),
      },
    });
    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(result.current.data).toEqual([
      { name: "email", typeText: "STRING" },
      { name: "id", typeText: "STRING" },
    ]);
  });

  it("falls back to the metric view only when the table read says NotFound", async () => {
    const getView = vi.fn(() => ({
      view: { columns: [{ name: "revenue", typeText: "DECIMAL" }] },
    }));
    const { result } = renderColumns(view, {
      tables: {
        getTable: () => {
          throw new ConnectError("not a table", Code.NotFound);
        },
      },
      views: { getView },
    });
    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(result.current.data).toEqual([
      { name: "revenue", typeText: "DECIMAL" },
    ]);
    expect(getView).toHaveBeenCalledTimes(1);
  });

  it.each([Code.PermissionDenied, Code.Unauthenticated, Code.Unavailable])(
    "does not fall back to the view on a %s table read",
    async (code) => {
      const getView = vi.fn(() => ({ view: { columns: [] } }));
      const { result } = renderColumns(table, {
        tables: {
          getTable: () => {
            throw new ConnectError("denied", code);
          },
        },
        views: { getView },
      });
      await waitFor(() => expect(result.current.isError).toBe(true));
      expect(getView).not.toHaveBeenCalled();
    },
  );

  it("reports an error when the view is also missing", async () => {
    const { result } = renderColumns(view, {
      tables: {
        getTable: () => {
          throw new ConnectError("not a table", Code.NotFound);
        },
      },
      views: {
        getView: () => {
          throw new ConnectError("no view", Code.NotFound);
        },
      },
    });
    await waitFor(() => expect(result.current.isError).toBe(true));
  });

  it.each([
    ["an unsupported asset", unsupported],
    ["no mapping", undefined],
  ])("makes no request for %s", async (_, mapping) => {
    const getTable = vi.fn(() => tableReply([]));
    const { result } = renderColumns(mapping, {
      tables: { getTable },
    });
    expect(result.current.fetchStatus).toBe("idle");
    expect(result.current.data).toBeUndefined();
    expect(getTable).not.toHaveBeenCalled();
  });

  it("never lets an old table response repopulate a changed mapping", async () => {
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const transport = makeTransport(undefined, {
      tables: {
        getTable: async (request) => {
          if (request.table?.name === "customers") {
            await gate;
            return tableReply(["old_column"]);
          }
          return tableReply(["order_total"]);
        },
      },
    });
    const client = makeQueryClient();
    const { result, rerender } = renderHook(
      ({ mapping }: { mapping: typeof table }) => useMappingColumns(mapping),
      {
        initialProps: { mapping: table },
        wrapper: ({ children }: { children: ReactNode }) =>
          createElement(Providers, { transport, client }, children),
      },
    );
    rerender({ mapping: otherTable });
    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(result.current.data).toEqual([
      { name: "order_total", typeText: "STRING" },
    ]);
    release();
    await waitFor(() =>
      expect(result.current.data).toEqual([
        { name: "order_total", typeText: "STRING" },
      ]),
    );
  });
});
