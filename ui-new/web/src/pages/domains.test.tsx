import { describe, expect, it, vi } from "vitest";
import { useState } from "react";
import { Code, ConnectError } from "@connectrpc/connect";
import { screen, waitFor, within } from "@testing-library/react";
import { PageState } from "@/gen/uc/v1/page_pb";
import userEvent from "@testing-library/user-event";

vi.mock("@tanstack/react-router", () => import("@/test/tanstack-router-mock"));

import { renderWithProviders, type RpcHandlers } from "@/test/providers";
import DomainsList from "@/pages/DomainsList";
import DomainDetails, { type DomainSearch } from "@/pages/DomainDetails";

function TestDomainDetails({ domainId }: { domainId: string }) {
  const [search, setSearch] = useState<DomainSearch>({});
  return (
    <DomainDetails
      domainId={domainId}
      search={search}
      onSearchChange={setSearch}
    />
  );
}

const domains = [
  {
    name: "domains/marketing",
    domainId: "marketing",
    tagKey: "business_area",
    effectiveDraft: false,
  },
  {
    name: "domains/finance",
    domainId: "finance",
    tagKey: "area",
    effectiveDraft: true,
  },
];

const domainRpc: RpcHandlers = {
  domains: {
    listDomains: () => ({ domains }),
    getDomain: () => ({
      domain: { name: "domains/finance", domainId: "finance", tagKey: "area" },
    }),
  },
};

describe("domain screens", () => {
  it("renders_domains_sorted_by_name", async () => {
    renderWithProviders(<DomainsList />, { rpc: domainRpc });
    await screen.findByRole("link", { name: /finance/ });
    const hrefs = screen
      .getAllByRole("link")
      .map((a) => a.getAttribute("href"))
      .filter((href) => href?.startsWith("/domains/"));
    expect(hrefs).toEqual(["/domains/finance", "/domains/marketing"]);
  });

  it("retries a failed domain-list request", async () => {
    let attempts = 0;
    renderWithProviders(<DomainsList />, {
      rpc: {
        domains: {
          listDomains: () => {
            attempts++;
            if (attempts === 1) {
              throw new ConnectError("Unavailable", Code.Unavailable);
            }
            return { domains };
          },
        },
      },
    });

    expect(await screen.findByRole("alert")).toHaveTextContent("Unavailable");
    await userEvent.click(screen.getByRole("button", { name: "Try again" }));
    expect(
      await screen.findByRole("link", { name: /finance/ }),
    ).toBeInTheDocument();
    expect(attempts).toBe(2);
  });

  it("domain_tabs_show_counts", async () => {
    const pageFilters: string[] = [];
    renderWithProviders(<TestDomainDetails domainId="finance" />, {
      rpc: {
        domains: {
          getDomain: domainRpc.domains?.getDomain,
          listDomainAssets: () => ({
            assets: [
              {
                securableType: "table",
                fullName: "acme.sales.customers",
              },
              {
                securableType: "table",
                fullName: "acme.sales.orders",
              },
              {
                securableType: "function",
                fullName: "acme.sales.net_revenue",
              },
            ],
          }),
        },
        pages: {
          listPages: (request) => {
            pageFilters.push(request.domain ?? "");
            return {
              pages: [
                {
                  name: "pages/p1",
                  domain: "domains/finance",
                  displayName: "Revenue policy",
                },
              ],
            };
          },
        },
      },
    });

    expect(
      await screen.findByRole("tab", { name: "Assets (3)" }),
    ).toBeInTheDocument();
    expect(
      await screen.findByRole("tab", { name: "Pages (1)" }),
    ).toBeInTheDocument();
    expect(pageFilters).toContain("domains/finance");
  });

  it("lists directly tagged assets", async () => {
    renderWithProviders(<TestDomainDetails domainId="finance" />, {
      rpc: {
        domains: {
          getDomain: domainRpc.domains?.getDomain,
          listDomainAssets: () => ({
            assets: [
              {
                securableType: "table",
                fullName: "acme.sales.customers",
              },
              {
                securableType: "table",
                fullName: "acme.sales.orders",
              },
            ],
          }),
        },
      },
    });

    expect(await screen.findByText("customers")).toBeInTheDocument();
    expect(screen.queryByText(/inherited from/)).not.toBeInTheDocument();
    expect(screen.getByRole("link", { name: /customers/ })).toHaveAttribute(
      "href",
      "/catalog/acme/sales/member/customers",
    );
  });

  it("unknown_page_state_shows_unknown", async () => {
    renderWithProviders(<TestDomainDetails domainId="finance" />, {
      rpc: {
        domains: {
          getDomain: domainRpc.domains?.getDomain,
          listDomainAssets: () => ({ assets: [] }),
        },
        pages: {
          listPages: () => ({
            pages: [
              {
                name: "pages/p1",
                domain: "domains/finance",
                displayName: "Revenue policy",
                state: 99,
              },
            ],
          }),
        },
      },
    });

    await userEvent.click(
      await screen.findByRole("tab", { name: "Pages (1)" }),
    );
    expect(
      await screen.findByRole("link", { name: "Revenue policy" }),
    ).toHaveAttribute("href", "/pages/p1");
    expect(screen.getByText("Unknown")).toBeInTheDocument();
  });

  it("draft_domain_badge", async () => {
    renderWithProviders(<DomainsList />, { rpc: domainRpc });
    const finance = await screen.findByRole("link", { name: /finance/ });
    const marketing = screen.getByRole("link", { name: /marketing/ });
    expect(within(finance).getByText("Draft")).toBeInTheDocument();
    expect(within(marketing).queryByText("Draft")).not.toBeInTheDocument();
  });
});

it("labels an unspecified domain page state Unknown", async () => {
  renderWithProviders(<TestDomainDetails domainId="finance" />, {
    rpc: {
      domains: {
        getDomain: domainRpc.domains?.getDomain,
        listDomainAssets: () => ({ assets: [] }),
      },
      snippets: { listSnippets: () => ({ snippets: [] }) },
      pages: {
        listPages: () => ({
          pages: [
            {
              name: "pages/p",
              domain: "domains/finance",
              displayName: "Policy",
            },
          ],
        }),
      },
      knowledge: { listKnowledgeSources: () => ({ sources: [] }) },
    },
  });
  await userEvent.click(await screen.findByRole("tab", { name: /Pages/ }));
  expect(await screen.findByText("Unknown")).toBeInTheDocument();
});

it("links the domain detail breadcrumb back to domains", async () => {
  renderWithProviders(<TestDomainDetails domainId="finance" />, {
    rpc: domainRpc,
  });
  expect(screen.getByRole("link", { name: "Domains" })).toHaveAttribute(
    "href",
    "/domains",
  );
});

it("links the domain header to the graph view", async () => {
  renderWithProviders(<TestDomainDetails domainId="finance" />, {
    rpc: domainRpc,
  });
  expect(await screen.findByRole("link", { name: "Graph" })).toHaveAttribute(
    "href",
    "/domains/finance/graph",
  );
});

it("shows the domain tag key label without changing its case", async () => {
  renderWithProviders(<TestDomainDetails domainId="finance" />, {
    rpc: {
      domains: {
        getDomain: () => ({
          domain: {
            name: "domains/finance",
            domainId: "finance",
            tagKey: "Finance",
          },
        }),
      },
    },
  });
  const badge = await screen.findByText("Tag key: Finance");
  expect(badge).not.toHaveClass("uppercase");
});

it("hides the graph link when the domain is unavailable", async () => {
  renderWithProviders(<TestDomainDetails domainId="no-such-domain" />, {
    rpc: {
      domains: {
        getDomain: () => {
          throw new ConnectError("Domain not found", Code.NotFound);
        },
      },
    },
  });

  expect(await screen.findByRole("alert")).toHaveTextContent(
    "Domain not found",
  );
  expect(screen.queryByRole("link", { name: "Graph" })).not.toBeInTheDocument();
});

describe("typed domain pages", () => {
  const classPage = {
    name: "pages/customer",
    domain: "domains/finance",
    displayName: "Customer",
    pageType: "CLASS",
    state: PageState.DRAFT,
  };
  const policyPage = {
    name: "pages/policy",
    domain: "domains/finance",
    displayName: "Policy",
    state: PageState.DRAFT,
  };
  const emptyTabs: RpcHandlers = {
    domains: {
      getDomain: domainRpc.domains?.getDomain,
      listDomainAssets: () => ({ assets: [] }),
    },
    snippets: { listSnippets: () => ({ snippets: [] }) },
    knowledge: { listKnowledgeSources: () => ({ sources: [] }) },
  };

  it("shows Name, Type, State and Updated for every page type", async () => {
    const rows = [
      { name: "pages/guide", displayName: "Guide", pageType: "DEFAULT" },
      { name: "pages/customer", displayName: "Customer", pageType: "CLASS" },
      {
        name: "pages/email",
        displayName: "Email",
        pageType: "PROPERTY",
        appliesTo: "pages/customer",
      },
      {
        name: "pages/places",
        displayName: "Places",
        pageType: "RELATIONSHIP",
        origin: "pages/customer",
        destination: "pages/customer",
      },
    ];
    renderWithProviders(<TestDomainDetails domainId="finance" />, {
      rpc: {
        ...emptyTabs,
        pages: {
          listPages: (request) => ({
            pages: request.domain ? rows : [classPage],
          }),
        },
      },
    });

    await userEvent.click(
      await screen.findByRole("tab", { name: "Pages (4)" }),
    );
    const table = await screen.findByRole("table");
    expect(
      within(table)
        .getAllByRole("columnheader")
        .map((header) => header.textContent),
    ).toEqual(["Name", "Type", "State", "Updated"]);
    for (const [name, type] of [
      ["Guide", "Default"],
      ["Customer", "Class"],
      ["Email · Customer", "Property"],
      ["Places · Customer → Customer", "Relationship"],
    ]) {
      const row = (await within(table).findByRole("link", { name })).closest(
        "tr",
      )!;
      expect(within(row).getAllByRole("cell")[1]).toHaveTextContent(type);
    }
  });

  it("wraps long page names while retaining their class context", async () => {
    const longName = "LongPropertyName".repeat(30);
    renderWithProviders(<TestDomainDetails domainId="finance" />, {
      rpc: {
        ...emptyTabs,
        pages: {
          listPages: (request) => ({
            pages: request.domain
              ? [
                  {
                    name: "pages/long-property",
                    displayName: longName,
                    pageType: "PROPERTY",
                    appliesTo: "pages/customer",
                  },
                ]
              : [classPage],
          }),
        },
      },
    });

    await userEvent.click(
      await screen.findByRole("tab", { name: "Pages (1)" }),
    );
    const link = await screen.findByRole("link", {
      name: `${longName} · Customer`,
    });
    const table = link.closest("table")!;
    const cells = within(link.closest("tr")!).getAllByRole("cell");
    expect(table).toHaveClass("table-fixed");
    for (const cell of cells) {
      expect(cell).toHaveClass(
        "min-w-0",
        "whitespace-normal",
        "[overflow-wrap:anywhere]",
      );
      expect(cell).not.toHaveClass("break-words");
    }
    expect(within(link).getByText("· Customer")).toHaveClass(
      "text-muted-foreground",
    );
  });

  it("domain_type_filter_preserves_total_and_scope", async () => {
    const pageFilters: { domain?: string; pageType?: string }[] = [];
    renderWithProviders(<TestDomainDetails domainId="finance" />, {
      rpc: {
        ...emptyTabs,
        pages: {
          listPages: (request) => {
            pageFilters.push({
              domain: request.domain,
              pageType: request.pageType,
            });
            const all = [classPage, policyPage];
            return {
              pages: request.pageType
                ? all.filter((page) => page.pageType === request.pageType)
                : all,
            };
          },
        },
      },
    });
    await userEvent.click(
      await screen.findByRole("tab", { name: "Pages (2)" }),
    );
    expect(
      await screen.findByRole("columnheader", { name: "Type" }),
    ).toBeInTheDocument();
    expect(screen.getByRole("link", { name: "Policy" })).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Class" }));
    await waitFor(() =>
      expect(
        screen.queryByRole("link", { name: "Policy" }),
      ).not.toBeInTheDocument(),
    );
    expect(screen.getByRole("link", { name: "Customer" })).toBeInTheDocument();
    const tab = screen.getByRole("tab", { name: "Pages (2)" });
    expect(tab).toHaveAttribute("aria-selected", "true");
    expect(screen.getByRole("tab", { name: "Assets (0)" })).toBeInTheDocument();
    expect(pageFilters).toContainEqual({
      domain: "domains/finance",
      pageType: undefined,
    });
    expect(pageFilters).toContainEqual({
      domain: "domains/finance",
      pageType: "CLASS",
    });
    // The one class-name read beside the names lists every readable class
    // across domains; it alone is identified by page_type "CLASS" with no
    // domain. Every other list call must stay scoped to the domain.
    const globalClassReads = pageFilters.filter(
      (f) => f.domain === undefined && f.pageType === "CLASS",
    );
    expect(globalClassReads).toEqual([
      { domain: undefined, pageType: "CLASS" },
    ]);
    expect(
      pageFilters
        .filter((f) => !globalClassReads.includes(f))
        .every((f) => f.domain === "domains/finance"),
    ).toBe(true);
  });

  it("domain_type_filter_error_and_empty_retry", async () => {
    let typedAttempts = 0;
    renderWithProviders(<TestDomainDetails domainId="finance" />, {
      rpc: {
        ...emptyTabs,
        pages: {
          listPages: (request) => {
            // The class-name read beside the names carries no domain filter
            // and is not part of the counted typed-filter attempts.
            if (request.pageType !== "CLASS" || request.domain === undefined) {
              return { pages: [classPage, policyPage] };
            }
            typedAttempts++;
            if (typedAttempts === 1) {
              throw new ConnectError("Unavailable", Code.Unavailable);
            }
            return { pages: [] };
          },
        },
      },
    });
    await userEvent.click(
      await screen.findByRole("tab", { name: "Pages (2)" }),
    );
    await userEvent.click(await screen.findByRole("button", { name: "Class" }));
    expect(await screen.findByRole("alert")).toHaveTextContent("Unavailable");
    await userEvent.click(screen.getByRole("button", { name: "Try again" }));
    expect(await screen.findByText("No pages.")).toBeInTheDocument();
    expect(typedAttempts).toBe(2);
    expect(screen.getByRole("tab", { name: "Pages (2)" })).toBeInTheDocument();
  });

  it("shows the class beside property and relationship names in the Pages tab", async () => {
    renderWithProviders(<TestDomainDetails domainId="finance" />, {
      rpc: {
        ...emptyTabs,
        pages: {
          // The class-name read has no domain filter; the tab's row reads are
          // scoped to the domain.
          listPages: (request) =>
            request.domain === undefined
              ? {
                  pages: [
                    {
                      name: "pages/customer",
                      domain: "domains/finance",
                      displayName: "Customer",
                      pageType: "CLASS",
                      state: PageState.DRAFT,
                    },
                    {
                      name: "pages/order",
                      domain: "domains/finance",
                      displayName: "Order",
                      pageType: "CLASS",
                      state: PageState.DRAFT,
                    },
                  ],
                }
              : {
                  pages: [
                    {
                      name: "pages/id-1",
                      domain: "domains/finance",
                      displayName: "id",
                      pageType: "PROPERTY",
                      appliesTo: "pages/customer",
                      state: PageState.DRAFT,
                    },
                    {
                      name: "pages/id-2",
                      domain: "domains/finance",
                      displayName: "id",
                      pageType: "PROPERTY",
                      appliesTo: "pages/order",
                      state: PageState.DRAFT,
                    },
                    {
                      name: "pages/places",
                      domain: "domains/finance",
                      displayName: "places",
                      pageType: "RELATIONSHIP",
                      origin: "pages/customer",
                      destination: "pages/order",
                      state: PageState.DRAFT,
                    },
                  ],
                },
        },
      },
    });
    await userEvent.click(
      await screen.findByRole("tab", { name: "Pages (3)" }),
    );
    expect(
      await screen.findByRole("link", { name: "id · Customer" }),
    ).toBeInTheDocument();
    expect(
      screen.getByRole("link", { name: "id · Order" }),
    ).toBeInTheDocument();
    expect(
      screen.getByRole("link", { name: "places · Customer → Order" }),
    ).toBeInTheDocument();
  });
});

it("does not offer a domain export download", async () => {
  renderWithProviders(<TestDomainDetails domainId="finance" />, {
    rpc: domainRpc,
  });
  expect(
    await screen.findByRole("link", { name: "Graph" }),
  ).toBeInTheDocument();
  expect(
    screen.queryByRole("button", { name: "Download .ttl" }),
  ).not.toBeInTheDocument();
});

it("expands tagged catalogs and schemas lazily, paging inherited assets", async () => {
  const calls: string[] = [];
  renderWithProviders(<TestDomainDetails domainId="finance" />, {
    rpc: {
      domains: {
        getDomain: domainRpc.domains?.getDomain,
        listDomainAssets: () => ({
          assets: [{ securableType: "catalog", fullName: "main" }],
        }),
      },
      schemas: {
        listSchemas: (request) => {
          calls.push(`schemas:${request.page?.pageToken ?? ""}`);
          return request.page?.pageToken
            ? { schemas: [{ name: "finance", fullName: "main.finance" }] }
            : { schemas: [], page: { nextPageToken: "next" } };
        },
      },
      tables: {
        listTables: () => {
          calls.push("tables");
          return {
            tables: [{ name: "orders", fullName: "main.finance.orders" }],
          };
        },
      },
      views: {
        listViews: () => {
          calls.push("views");
          return { views: [] };
        },
      },
      volumes: {
        listVolumes: () => {
          calls.push("volumes");
          return {
            volumes: [{ name: "files", fullName: "main.finance.files" }],
          };
        },
      },
      functions: {
        listFunctions: () => {
          calls.push("functions");
          return {
            functions: [{ name: "count", fullName: "main.finance.count" }],
          };
        },
      },
      models: {
        listRegisteredModels: () => {
          calls.push("models");
          return {
            models: [{ name: "forecast", fullName: "main.finance.forecast" }],
          };
        },
      },
    },
  });
  const catalog = await screen.findByRole("button", { name: "Expand main" });
  expect(calls).toEqual([]);
  await userEvent.click(catalog);
  expect(
    await screen.findByRole("button", { name: "Expand main.finance" }),
  ).toBeInTheDocument();
  expect(calls).toEqual(["schemas:", "schemas:next"]);
  await userEvent.click(
    screen.getByRole("button", { name: "Expand main.finance" }),
  );
  expect(
    await screen.findByRole("link", { name: /orders/ }),
  ).toBeInTheDocument();
  expect(
    await screen.findByRole("link", { name: /files/ }),
  ).toBeInTheDocument();
  expect(
    await screen.findByRole("link", { name: /forecast/ }),
  ).toBeInTheDocument();
  expect(
    await screen.findByRole("link", { name: /count/ }),
  ).toBeInTheDocument();
  expect(calls).toEqual(
    expect.arrayContaining([
      "tables",
      "views",
      "volumes",
      "models",
      "functions",
    ]),
  );
});

it("shows a readable error when a catalog expansion fails", async () => {
  renderWithProviders(<TestDomainDetails domainId="finance" />, {
    rpc: {
      domains: {
        getDomain: domainRpc.domains?.getDomain,
        listDomainAssets: () => ({
          assets: [{ securableType: "catalog", fullName: "main" }],
        }),
      },
      schemas: {
        listSchemas: () => {
          throw new ConnectError(
            "Schema listing refused",
            Code.PermissionDenied,
          );
        },
      },
    },
  });
  await userEvent.click(
    await screen.findByRole("button", { name: "Expand main" }),
  );
  expect(await screen.findByRole("alert")).toHaveTextContent(
    "Schema listing refused",
  );
  expect(screen.getByRole("button", { name: "Try again" })).toBeInTheDocument();
});

it("creates a domain with a free-form tag key defaulted to its ID", async () => {
  const calls: unknown[] = [];
  renderWithProviders(<DomainsList />, {
    rpc: {
      domains: {
        listDomains: () => ({ domains: [] }),
        createDomain: (request) => {
          calls.push(request);
          return {
            domain: {
              name: "domains/finance",
              domainId: "finance",
              tagKey: request.tagKey,
            },
          };
        },
      },
    },
  });
  await userEvent.click(screen.getByRole("button", { name: "Create domain" }));
  await userEvent.type(screen.getByLabelText("Domain ID"), "finance");
  expect(screen.getByLabelText("Tag key")).toHaveValue("finance");
  await userEvent.clear(screen.getByLabelText("Tag key"));
  await userEvent.type(screen.getByLabelText("Tag key"), "department code");
  await userEvent.click(screen.getByRole("button", { name: "Create" }));
  await waitFor(() =>
    expect(calls).toEqual([
      expect.objectContaining({
        domainId: "finance",
        tagKey: "department code",
      }),
    ]),
  );
});

it("does not request or display administrator-only snippets and sources", async () => {
  const snippets = vi.fn(() => ({ snippets: [] }));
  const sources = vi.fn(() => ({ sources: [] }));
  renderWithProviders(<TestDomainDetails domainId="finance" />, {
    rpc: {
      ...domainRpc,
      snippets: { listSnippets: snippets },
      knowledge: { listKnowledgeSources: sources },
      pages: { listPages: () => ({ pages: [] }) },
    },
  });
  await screen.findByRole("tab", { name: /Assets/ });
  expect(
    screen.queryByRole("tab", { name: /Snippets/ }),
  ).not.toBeInTheDocument();
  expect(
    screen.queryByRole("tab", { name: /Sources/ }),
  ).not.toBeInTheDocument();
  expect(snippets).not.toHaveBeenCalled();
  expect(sources).not.toHaveBeenCalled();
});

it("does not fetch table details while listing direct members", async () => {
  const getTable = vi.fn(() => ({ table: {} }));
  renderWithProviders(<TestDomainDetails domainId="finance" />, {
    rpc: {
      domains: {
        getDomain: domainRpc.domains?.getDomain,
        listDomainAssets: () => ({
          assets: [
            { securableType: "table", fullName: "main.finance.metrics" },
          ],
        }),
      },
      tables: { getTable },
    },
  });
  expect(await screen.findByRole("link", { name: /metrics/ })).toHaveAttribute(
    "href",
    "/catalog/main/finance/member/metrics",
  );
  expect(getTable).not.toHaveBeenCalled();
});

it("validates a reserved tag key inline before creating a domain", async () => {
  const createDomain = vi.fn(() => ({
    domain: {
      name: "domains/finance",
      domainId: "finance",
      tagKey: "system.private",
    },
  }));
  renderWithProviders(<DomainsList />, {
    rpc: { domains: { listDomains: () => ({ domains: [] }), createDomain } },
  });
  await userEvent.click(screen.getByRole("button", { name: "Create domain" }));
  await userEvent.type(screen.getByLabelText("Domain ID"), "finance");
  await userEvent.clear(screen.getByLabelText("Tag key"));
  await userEvent.type(screen.getByLabelText("Tag key"), "system.private");
  await userEvent.click(screen.getByRole("button", { name: "Create" }));
  expect(await screen.findByRole("alert")).toHaveTextContent(/reserved/i);
  expect(createDomain).not.toHaveBeenCalled();
});

it("marks an inherited child Direct when the child is also tagged", async () => {
  renderWithProviders(<TestDomainDetails domainId="finance" />, {
    rpc: {
      domains: {
        getDomain: domainRpc.domains?.getDomain,
        listDomainAssets: () => ({
          assets: [
            { securableType: "schema", fullName: "main.finance" },
            { securableType: "table", fullName: "main.finance.orders" },
          ],
        }),
      },
      tables: {
        listTables: () => ({
          tables: [{ name: "orders", fullName: "main.finance.orders" }],
        }),
      },
      views: { listViews: () => ({ views: [] }) },
      volumes: { listVolumes: () => ({ volumes: [] }) },
      models: { listRegisteredModels: () => ({ models: [] }) },
      functions: { listFunctions: () => ({ functions: [] }) },
    },
  });
  await userEvent.click(
    await screen.findByRole("button", { name: "Expand main.finance" }),
  );
  await waitFor(() =>
    expect(screen.getAllByRole("link", { name: /orders/ })).toHaveLength(2),
  );
  for (const link of screen.getAllByRole("link", { name: /orders/ }))
    expect(link.closest("li")).toHaveTextContent("Direct");
});

it("keeps loaded schema children visible when one list fails", async () => {
  let failing = true;
  renderWithProviders(<TestDomainDetails domainId="finance" />, {
    rpc: {
      domains: {
        getDomain: domainRpc.domains?.getDomain,
        listDomainAssets: () => ({
          assets: [{ securableType: "schema", fullName: "main.finance" }],
        }),
      },
      tables: {
        listTables: () => ({
          tables: [{ name: "orders", fullName: "main.finance.orders" }],
        }),
      },
      views: { listViews: () => ({ views: [] }) },
      volumes: { listVolumes: () => ({ volumes: [] }) },
      models: {
        listRegisteredModels: () => {
          if (failing)
            throw new ConnectError("Models unavailable", Code.Unavailable);
          return {
            models: [{ name: "forecast", fullName: "main.finance.forecast" }],
          };
        },
      },
      functions: { listFunctions: () => ({ functions: [] }) },
    },
  });
  await userEvent.click(
    await screen.findByRole("button", { name: "Expand main.finance" }),
  );
  expect(
    await screen.findByRole("link", { name: /orders/ }),
  ).toBeInTheDocument();
  expect(screen.getByRole("alert")).toHaveTextContent("Models unavailable");
  failing = false;
  await userEvent.click(screen.getByRole("button", { name: "Try again" }));
  expect(
    await screen.findByRole("link", { name: /forecast/ }),
  ).toBeInTheDocument();
  expect(screen.getByRole("link", { name: /orders/ })).toBeInTheDocument();
});
