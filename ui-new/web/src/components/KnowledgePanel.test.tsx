import { expect, it, vi } from "vitest";
import { Code, ConnectError } from "@connectrpc/connect";
import { screen, waitFor } from "@testing-library/react";

vi.mock("@tanstack/react-router", () => import("@/test/tanstack-router-mock"));

import KnowledgePanel from "@/components/KnowledgePanel";
import { PageState } from "@/gen/uc/v1/page_pb";
import {
  makeQueryClient,
  makeTransport,
  renderWithProviders,
} from "@/test/providers";

it("shows only published pages linked to the table and no snippets", async () => {
  const states: number[] = [];
  renderWithProviders(<KnowledgePanel fullName="main.sales.orders" />, {
    rpc: {
      pages: {
        listPages: (request) => {
          states.push(request.state ?? 0);
          return {
            pages: [
              { name: "pages/one", displayName: "Orders" },
              { name: "pages/two", displayName: "Unrelated" },
            ],
          };
        },
        listPageAssetLinks: (request) => ({
          assetLinks:
            request.pageId === "one" && request.category === "RELATED_ASSETS"
              ? [
                  {
                    name: "pages/one/links/a",
                    assetType: "ASSET_TYPE_UC_TABLE",
                    assetId: "main.sales.orders",
                  },
                ]
              : [],
        }),
      },
    },
  });
  expect(await screen.findByRole("link", { name: "Orders" })).toHaveAttribute(
    "href",
    "/pages/one",
  );
  expect(
    screen.queryByRole("link", { name: "Unrelated" }),
  ).not.toBeInTheDocument();
  expect(screen.queryByText("Snippets")).not.toBeInTheDocument();
  expect(states).toContain(PageState.PUBLISHED);
});

it("keeps linked pages visible when one link list fails and retries", async () => {
  const { default: userEvent } = await import("@testing-library/user-event");
  let failing = true;
  renderWithProviders(<KnowledgePanel fullName="main.sales.orders" />, {
    rpc: {
      pages: {
        listPages: () => ({
          pages: [
            { name: "pages/one", displayName: "First" },
            { name: "pages/two", displayName: "Second" },
          ],
        }),
        listPageAssetLinks: (request) => {
          if (
            request.pageId === "two" &&
            request.category === "RELATED_ASSETS" &&
            failing
          )
            throw new ConnectError("Link list unavailable", Code.Unavailable);
          return {
            assetLinks:
              request.category === "RELATED_ASSETS"
                ? [
                    {
                      name: `links/${request.pageId}`,
                      assetType: "ASSET_TYPE_UC_TABLE",
                      assetId: "main.sales.orders",
                    },
                  ]
                : [],
          };
        },
      },
    },
  });
  expect(
    await screen.findByRole("link", { name: "First" }),
  ).toBeInTheDocument();
  expect(
    screen.queryByRole("link", { name: "Second" }),
  ).not.toBeInTheDocument();
  expect(screen.getByRole("alert")).toHaveTextContent("Link list unavailable");
  failing = false;
  await userEvent.click(
    screen.getByRole("button", { name: "Retry RELATED_ASSETS links for two" }),
  );
  expect(
    await screen.findByRole("link", { name: "Second" }),
  ).toBeInTheDocument();
});

it("checks a bounded page batch, then checks more on demand", async () => {
  const { default: userEvent } = await import("@testing-library/user-event");
  const pages = Array.from({ length: 12 }, (_, index) => ({
    name: `pages/p${index + 1}`,
    displayName: `Order ${index + 1}`,
  }));
  const listPages = vi.fn(() => ({ pages }));
  const listPageAssetLinks = vi.fn((request) => ({
    assetLinks:
      request.category === "RELATED_ASSETS" &&
      ["p1", "p12"].includes(request.pageId)
        ? [
            {
              name: `links/${request.pageId}`,
              assetType: "ASSET_TYPE_UC_TABLE",
              assetId: "main.sales.orders",
            },
          ]
        : [],
  }));
  renderWithProviders(<KnowledgePanel fullName="main.sales.orders" />, {
    rpc: { pages: { listPages, listPageAssetLinks } },
  });

  expect(
    await screen.findByText("Checked 10 of 12 published pages."),
  ).toBeInTheDocument();
  expect(listPages).toHaveBeenCalledTimes(1);
  expect(listPageAssetLinks).toHaveBeenCalledTimes(30);
  expect(screen.getByRole("link", { name: "Order 1" })).toBeInTheDocument();
  expect(
    screen.queryByRole("link", { name: "Order 12" }),
  ).not.toBeInTheDocument();

  await userEvent.click(
    screen.getByRole("button", { name: "Check more pages" }),
  );
  expect(
    await screen.findByText("Checked 12 of 12 published pages."),
  ).toBeInTheDocument();
  expect(listPageAssetLinks).toHaveBeenCalledTimes(36);
  expect(screen.getByRole("link", { name: "Order 12" })).toBeInTheDocument();
});

it("reuses the published page list when opening another table view", async () => {
  const pages = Array.from({ length: 12 }, (_, index) => ({
    name: `pages/p${index + 1}`,
    displayName: `Order ${index + 1}`,
  }));
  const listPages = vi.fn(() => ({ pages }));
  const listPageAssetLinks = vi.fn(() => ({ assetLinks: [] }));
  const rpc = { pages: { listPages, listPageAssetLinks } };
  const client = makeQueryClient();
  const transport = makeTransport(undefined, rpc);
  const first = renderWithProviders(
    <KnowledgePanel fullName="main.sales.orders" />,
    { client, transport },
  );
  await waitFor(() => expect(listPageAssetLinks).toHaveBeenCalledTimes(30));
  expect(
    await screen.findByText("Checked 10 of 12 published pages."),
  ).toBeInTheDocument();
  expect(listPages).toHaveBeenCalledTimes(1);

  first.unmount();
  renderWithProviders(<KnowledgePanel fullName="main.sales.customers" />, {
    client,
    transport,
  });
  expect(
    await screen.findByText("Checked 10 of 12 published pages."),
  ).toBeInTheDocument();
  expect(listPages).toHaveBeenCalledTimes(1);
});

it("retries each failed page link list separately", async () => {
  const { default: userEvent } = await import("@testing-library/user-event");
  const failing = new Set(["SOURCE", "RELATED_ASSETS"]);
  const calls: string[] = [];
  renderWithProviders(<KnowledgePanel fullName="main.sales.orders" />, {
    rpc: {
      pages: {
        listPages: () => ({
          pages: [
            { name: "pages/one", displayName: "First" },
            { name: "pages/two", displayName: "Second" },
          ],
        }),
        listPageAssetLinks: (request) => {
          if (request.pageId === "two") calls.push(request.category);
          if (request.pageId === "two" && failing.has(request.category))
            throw new ConnectError("Link list unavailable", Code.Unavailable);
          return {
            assetLinks:
              request.category === "SOURCE"
                ? [
                    {
                      name: `links/${request.pageId}`,
                      assetType: "ASSET_TYPE_UC_TABLE",
                      assetId: "main.sales.orders",
                    },
                  ]
                : [],
          };
        },
      },
    },
  });
  expect(
    await screen.findByRole("link", { name: "First" }),
  ).toBeInTheDocument();
  expect(screen.getAllByRole("alert")).toHaveLength(2);
  await userEvent.click(
    screen.getByRole("button", { name: "Retry SOURCE links for two" }),
  );
  await waitFor(() =>
    expect(calls.filter((category) => category === "SOURCE")).toHaveLength(2),
  );
  expect(screen.getAllByRole("alert")).toHaveLength(2);
  await waitFor(() =>
    expect(
      screen.getByRole("button", { name: "Retry SOURCE links for two" }),
    ).toBeEnabled(),
  );
  failing.delete("SOURCE");
  await userEvent.click(
    screen.getByRole("button", { name: "Retry SOURCE links for two" }),
  );
  expect(
    await screen.findByRole("link", { name: "Second" }),
  ).toBeInTheDocument();
  expect(screen.getAllByRole("alert")).toHaveLength(1);
  expect(calls.filter((category) => category === "SOURCE")).toHaveLength(3);
  expect(
    calls.filter((category) => category === "RELATED_ASSETS"),
  ).toHaveLength(1);
});
