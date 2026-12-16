import { expect, it, vi } from "vitest";
import { screen } from "@testing-library/react";

vi.mock("@tanstack/react-router", () => import("@/test/tanstack-router-mock"));

import { renderWithProviders } from "@/test/providers";
import SearchPage from "@/pages/SearchPage";

it("searches page names, synonyms and descriptions from the filtered page list", async () => {
  const requests: unknown[] = [];
  renderWithProviders(
    <SearchPage search={{ q: "margin", domain: "domains/sales" }} />,
    {
      rpc: {
        pages: {
          listPages: (request) => {
            requests.push(request);
            return {
              pages: [
                { name: "pages/name", displayName: "Margin" },
                {
                  name: "pages/synonym",
                  displayName: "Profit",
                  synonyms: ["Margin"],
                },
                {
                  name: "pages/description",
                  displayName: "Ratio",
                  description: "Gross margin",
                },
                { name: "pages/other", displayName: "Revenue" },
              ],
            };
          },
        },
      },
    },
  );
  expect(
    await screen.findByRole("link", { name: "Margin" }),
  ).toBeInTheDocument();
  expect(screen.getByRole("link", { name: "Profit" })).toBeInTheDocument();
  expect(screen.getByRole("link", { name: "Ratio" })).toBeInTheDocument();
  expect(
    screen.queryByRole("link", { name: "Revenue" }),
  ).not.toBeInTheDocument();
  expect(requests).toEqual([
    expect.objectContaining({ domain: "domains/sales" }),
  ]);
});

it("retains class context and wraps long page titles and descriptions", async () => {
  const title = "a".repeat(200);
  const description = "b".repeat(200);
  renderWithProviders(<SearchPage search={{}} />, {
    rpc: {
      pages: {
        listPages: (request) =>
          request.pageType === "CLASS"
            ? {
                pages: [
                  {
                    name: "pages/customer",
                    displayName: "Customer",
                    pageType: "CLASS",
                  },
                ],
              }
            : {
                pages: [
                  {
                    name: "pages/property",
                    displayName: title,
                    description,
                    pageType: "PROPERTY",
                    appliesTo: "pages/customer",
                  },
                ],
              },
      },
    },
  });
  const link = await screen.findByRole("link", { name: `${title} · Customer` });
  expect(link).toHaveClass("[overflow-wrap:anywhere]");
  expect(screen.getByText(description)).toHaveClass("[overflow-wrap:anywhere]");
});

it("drains page results and forwards domain, state and type filters", async () => {
  const requests: Array<{
    pageToken?: string;
    domain?: string;
    state?: number;
    pageType?: string;
  }> = [];
  renderWithProviders(
    <SearchPage
      search={{
        q: "profit",
        domain: "domains/sales",
        state: "PUBLISHED",
        pageType: "CLASS",
      }}
    />,
    {
      rpc: {
        pages: {
          listPages: (request) => {
            requests.push({
              pageToken: request.page?.pageToken,
              domain: request.domain,
              state: request.state,
              pageType: request.pageType,
            });
            return request.page?.pageToken
              ? { pages: [{ name: "pages/profit", displayName: "Profit" }] }
              : { pages: [], page: { nextPageToken: "next" } };
          },
        },
      },
    },
  );
  expect(
    await screen.findByRole("link", { name: "Profit" }),
  ).toBeInTheDocument();
  expect(requests).toEqual([
    {
      pageToken: undefined,
      domain: "domains/sales",
      state: 2,
      pageType: "CLASS",
    },
    { pageToken: "next", domain: "domains/sales", state: 2, pageType: "CLASS" },
  ]);
});

it("validates URL filters and preserves numeric query text", async () => {
  const { parseSearchParams } = await import("@/pages/SearchPage");
  expect(
    parseSearchParams({
      q: 2024,
      domain: "domains/sales",
      state: "DRAFT",
      pageType: "CLASS",
      kind: "METRIC",
    }),
  ).toEqual({
    q: "2024",
    domain: "domains/sales",
    state: "DRAFT",
    pageType: "CLASS",
  });
  expect(parseSearchParams({ state: "INVALID", pageType: "INVALID" })).toEqual(
    {},
  );
});

it("submits text and filters while preserving the selected type", async () => {
  const { default: userEvent } = await import("@testing-library/user-event");
  const { navigateMock } = await import("@/test/tanstack-router-mock");
  navigateMock.mockClear();
  renderWithProviders(<SearchPage search={{ pageType: "CLASS" }} />, {
    rpc: {
      domains: {
        listDomains: () => ({
          domains: [
            { name: "domains/sales", domainId: "sales", tagKey: "sales" },
          ],
        }),
      },
      pages: { listPages: () => ({ pages: [] }) },
    },
  });
  await userEvent.type(screen.getByLabelText("Query"), "margin");
  await userEvent.click(
    await screen.findByRole("combobox", { name: "Domain" }),
  );
  await userEvent.click(await screen.findByRole("option", { name: "sales" }));
  await userEvent.selectOptions(screen.getByLabelText("State"), "DRAFT");
  await userEvent.click(screen.getByRole("button", { name: "Search" }));
  expect(navigateMock).toHaveBeenLastCalledWith({
    to: "/search",
    search: {
      q: "margin",
      domain: "domains/sales",
      state: "DRAFT",
      pageType: "CLASS",
    },
  });
});

it("shows an error when the page list fails", async () => {
  const { Code, ConnectError } = await import("@connectrpc/connect");
  renderWithProviders(<SearchPage search={{}} />, {
    rpc: {
      pages: {
        listPages: () => {
          throw new ConnectError("List refused", Code.PermissionDenied);
        },
      },
    },
  });
  expect(await screen.findByRole("alert")).toHaveTextContent("List refused");
});

it("shows the domain for each page result", async () => {
  renderWithProviders(<SearchPage search={{}} />, {
    rpc: {
      pages: {
        listPages: () => ({
          pages: [
            { name: "pages/p", displayName: "Policy", domain: "domains/sales" },
          ],
        }),
      },
    },
  });
  expect(
    await screen.findByRole("group", { name: "Domain: sales" }),
  ).toBeInTheDocument();
});

it("offers readable domains as a search filter", async () => {
  const { default: userEvent } = await import("@testing-library/user-event");
  renderWithProviders(<SearchPage search={{}} />, {
    rpc: {
      domains: {
        listDomains: () => ({
          domains: [
            { name: "domains/sales", domainId: "sales", tagKey: "sales" },
          ],
        }),
      },
      pages: { listPages: () => ({ pages: [] }) },
    },
  });
  await userEvent.click(
    await screen.findByRole("combobox", { name: "Domain" }),
  );
  expect(
    await screen.findByRole("option", { name: "sales" }),
  ).toBeInTheDocument();
});

it("preserves the current domain when its choices fail to load", async () => {
  const { Code, ConnectError } = await import("@connectrpc/connect");
  const { default: userEvent } = await import("@testing-library/user-event");
  const { navigateMock } = await import("@/test/tanstack-router-mock");
  navigateMock.mockClear();
  renderWithProviders(<SearchPage search={{ domain: "domains/sales" }} />, {
    rpc: {
      domains: {
        listDomains: () => {
          throw new ConnectError("Domains unavailable", Code.Unavailable);
        },
      },
      pages: { listPages: () => ({ pages: [] }) },
    },
  });
  expect(
    await screen.findByText("Could not load domains."),
  ).toBeInTheDocument();
  await userEvent.type(screen.getByLabelText("Query"), "margin");
  await userEvent.click(screen.getByRole("button", { name: "Search" }));
  expect(navigateMock).toHaveBeenLastCalledWith({
    to: "/search",
    search: { q: "margin", domain: "domains/sales" },
  });
});
