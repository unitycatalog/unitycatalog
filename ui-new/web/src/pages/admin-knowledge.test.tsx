import { beforeEach, expect, it, vi } from "vitest";
import { act, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { Code, ConnectError } from "@connectrpc/connect";
import { PageState } from "@/gen/uc/v1/page_pb";
vi.mock("@tanstack/react-router", () => import("@/test/tanstack-router-mock"));
import { renderWithProviders } from "@/test/providers";
import { navigateMock } from "@/test/tanstack-router-mock";
import Snippets from "@/pages/Snippets";
import Sources from "@/pages/Sources";
import SnippetPromotion from "@/pages/SnippetPromotion";

const snippet = {
  name: "snippets/s1",
  displayName: "Travel",
  body: "# Travel guidance",
  synonyms: ["Trips"],
  domains: ["domains/finance"],
  source: "sources/wiki",
  externalId: "article-1",
  sourceUpdateTime: "2026-01-01T00:00:00Z",
  contentHash: "hash",
  createTime: "2026-01-02T00:00:00Z",
  assetLinks: [
    {
      category: "SOURCE",
      assetType: "ASSET_TYPE_EXTERNAL_URL",
      assetId: "https://example.org/travel",
    },
    {
      category: "SOURCE",
      assetType: "ASSET_TYPE_UC_TABLE",
      assetId: "main.finance.trips",
      assetScopeId: "scope",
    },
  ],
};
const domain = { name: "domains/finance", domainId: "finance" };
const source = {
  name: "sources/wiki",
  displayName: "Wiki",
  description: "Travel docs",
  latestRun: {
    state: "FINISHED",
    createdCount: 1,
    replacedCount: 2,
    unchangedCount: 3,
    failedCount: 4,
    droppedCount: 5,
    createTime: "2026-01-01T00:00:00Z",
  },
};
beforeEach(() => navigateMock.mockClear());

it("denies direct snippet and source views to non-admins", async () => {
  const denied = () => {
    throw new ConnectError("Admins only", Code.PermissionDenied);
  };
  const { unmount } = renderWithProviders(<Snippets />, {
    rpc: { snippets: { listSnippets: denied } },
  });
  expect(
    await screen.findByText("Only metastore admins can view snippets"),
  ).toBeInTheDocument();
  unmount();
  renderWithProviders(<Sources />, {
    rpc: { snippets: { listSnippets: denied } },
  });
  expect(
    await screen.findByText("Only metastore admins can view sources"),
  ).toBeInTheDocument();
});

it("filters, pages and opens snippet details", async () => {
  const list = vi.fn((request) =>
    request.page?.maxResults === 1
      ? { snippets: [] }
      : request.page?.pageToken
        ? {
            snippets: [
              { ...snippet, name: "snippets/s2", displayName: "Second" },
            ],
          }
        : { snippets: [snippet], page: { nextPageToken: "next" } },
  );
  renderWithProviders(
    <Snippets
      source="sources/wiki"
      domain="domains/finance"
      table="main.finance.trips"
    />,
    {
      rpc: {
        snippets: { listSnippets: list, getSnippet: () => ({ snippet }) },
        knowledge: { listKnowledgeSources: () => ({ sources: [source] }) },
      },
    },
  );
  await screen.findByRole("button", { name: "Travel" });
  expect(list).toHaveBeenCalledWith(
    expect.objectContaining({
      filter: expect.objectContaining({
        source: "sources/wiki",
        domain: "domains/finance",
        table: "main.finance.trips",
      }),
    }),
    expect.anything(),
  );
  await userEvent.click(screen.getByRole("button", { name: "Travel" }));
  const selected = screen.getByRole("button", { name: "Travel" });
  expect(selected).toHaveAttribute("aria-pressed", "true");
  expect(selected.closest('[data-slot="card"]')).toHaveClass(
    "border-primary",
    "bg-accent",
  );
  expect(screen.getByText("Wiki · article-1")).toBeInTheDocument();
  expect(await screen.findByText("article-1")).toBeInTheDocument();
  expect(screen.getByRole("link", { name: "finance" })).toHaveAttribute(
    "href",
    "/domains/finance",
  );
  expect(screen.getByText("Trips")).toBeInTheDocument();
  expect(
    screen.getByRole("link", { name: "main.finance.trips" }),
  ).toHaveAttribute("href", "/catalog/main/finance/table/trips");
  expect(
    screen.getByRole("link", { name: "https://example.org/travel" }),
  ).toHaveAttribute("href", "https://example.org/travel");
  await userEvent.click(screen.getByRole("button", { name: "Load more" }));
  expect(
    await screen.findByRole("button", { name: "Second" }),
  ).toBeInTheDocument();
  const promote = screen.getByRole("link", { name: "Promote to draft page" });
  expect(promote).toHaveAttribute("href", "/pages/new?fromSnippet=s1");
  expect(promote).toHaveClass("bg-primary");
});

it("distinguishes same-titled snippets by source and marks the selection", async () => {
  const duplicate = {
    ...snippet,
    name: "snippets/s2",
    source: "sources/other",
    externalId: "article-2",
  };
  renderWithProviders(<Snippets />, {
    rpc: {
      snippets: {
        listSnippets: (request) =>
          request.page?.maxResults === 1
            ? { snippets: [] }
            : { snippets: [snippet, duplicate] },
        getSnippet: (request) => ({
          snippet: request.snippetId === "s2" ? duplicate : snippet,
        }),
      },
      knowledge: {
        listKnowledgeSources: () => ({
          sources: [
            source,
            { ...source, name: "sources/other", displayName: "Catalog" },
          ],
        }),
      },
    },
  });

  const buttons = await screen.findAllByRole("button", { name: "Travel" });
  expect(screen.getByText("Wiki · article-1")).toBeInTheDocument();
  expect(screen.getByText("Catalog · article-2")).toBeInTheDocument();
  await userEvent.click(buttons[0]);
  expect(buttons[0]).toHaveAttribute("aria-pressed", "true");
  expect(buttons[1]).toHaveAttribute("aria-pressed", "false");
  expect(buttons[0].closest('[data-slot="card"]')).toHaveClass(
    "border-primary",
    "bg-accent",
  );
});

it("moves focus to the detail heading after keyboard selection", async () => {
  renderWithProviders(<Snippets />, {
    rpc: {
      snippets: {
        listSnippets: (request) =>
          request.page?.maxResults === 1
            ? { snippets: [] }
            : { snippets: [snippet] },
        getSnippet: () => ({ snippet }),
      },
      knowledge: { listKnowledgeSources: () => ({ sources: [source] }) },
    },
  });
  const select = await screen.findByRole("button", { name: "Travel" });
  select.focus();
  await userEvent.keyboard("{Enter}");

  const heading = await screen.findByRole("heading", { name: "Travel" });
  expect(heading).toHaveAttribute("tabindex", "-1");
  await waitFor(() => expect(heading).toHaveFocus());
});

it("shows latest source run and source-filtered snippet link", async () => {
  renderWithProviders(<Sources />, {
    rpc: {
      snippets: { listSnippets: () => ({ snippets: [] }) },
      knowledge: { listKnowledgeSources: () => ({ sources: [source] }) },
    },
  });
  expect(await screen.findByText("Travel docs")).toBeInTheDocument();
  expect(screen.getByText(/FINISHED/)).toBeInTheDocument();
  const counts = screen.getByText(/Created: 1/);
  expect(counts).toHaveTextContent("Replaced: 2");
  expect(counts).toHaveTextContent("Unchanged: 3");
  expect(counts).toHaveTextContent("Failed: 4");
  expect(counts).toHaveTextContent("Dropped: 5");
  expect(screen.getByText(/Started:/)).toHaveTextContent(
    "2026-01-01T00:00:00Z",
  );
  expect(screen.getByRole("link", { name: "View snippets" })).toHaveAttribute(
    "href",
    "/snippets?source=sources%2Fwiki",
  );
});

it("prefills a draft and creates its links after the page", async () => {
  const calls: unknown[] = [];
  renderWithProviders(<SnippetPromotion snippetId="s1" />, {
    rpc: {
      snippets: {
        listSnippets: () => ({ snippets: [] }),
        getSnippet: () => ({ snippet }),
      },
      domains: { listDomains: () => ({ domains: [domain] }) },
      pages: {
        createPage: (req) => {
          calls.push(req);
          return {
            page: {
              name: "pages/p1",
              domain: domain.name,
              displayName: "Travel",
            },
          };
        },
        createPageAssetLink: (req) => {
          calls.push(req);
          return {
            assetLink: {
              name: "links/l1",
              assetType: req.assetType,
              assetId: req.assetId,
            },
          };
        },
      },
    },
  });
  expect(await screen.findByLabelText("Name")).toHaveValue("Travel");
  expect(screen.getByLabelText("Body")).toHaveValue("# Travel guidance");
  expect(screen.getByLabelText("Synonyms (one per line)")).toHaveValue("Trips");
  expect(screen.getByRole("combobox", { name: "Domain" })).toHaveTextContent(
    "finance",
  );
  await userEvent.click(screen.getByRole("button", { name: "Save" }));
  await waitFor(() =>
    expect(navigateMock).toHaveBeenCalledWith(
      expect.objectContaining({ to: "/pages/$page", params: { page: "p1" } }),
    ),
  );
  expect(calls).toHaveLength(3);
  expect(calls[0]).toEqual(
    expect.objectContaining({
      displayName: "Travel",
      domain: "domains/finance",
      state: PageState.DRAFT,
      requestId: expect.stringMatching(/^[a-f\d-]{36}$/),
    }),
  );
  expect(calls[1]).toEqual(
    expect.objectContaining({
      category: "SOURCE",
      assetId: "https://example.org/travel",
    }),
  );
  expect(calls[2]).toEqual(
    expect.objectContaining({
      category: "RELATED_ASSETS",
      assetId: "main.finance.trips",
    }),
  );
});

it("attributes the page to its source snippet and previews links to create", async () => {
  renderWithProviders(<SnippetPromotion snippetId="s1" />, {
    rpc: {
      snippets: {
        listSnippets: () => ({ snippets: [] }),
        getSnippet: () => ({ snippet }),
      },
      domains: { listDomains: () => ({ domains: [domain] }) },
    },
  });

  await screen.findByLabelText("Name");
  expect(screen.getByText(/From snippet/)).toBeInTheDocument();
  expect(screen.getByRole("link", { name: "Travel" })).toHaveAttribute(
    "href",
    "/snippets?source=sources%2Fwiki",
  );
  const preview = screen.getByRole("list", { name: "Links to create" });
  expect(preview).toHaveTextContent("SOURCE: https://example.org/travel");
  expect(preview).toHaveTextContent("RELATED_ASSETS: main.finance.trips");
});

it("keeps a created draft visible and retries only failed links", async () => {
  const create = vi.fn(() => ({
    page: { name: "pages/p1", domain: domain.name, displayName: "Travel" },
  }));
  const link = vi.fn((req) => {
    if (
      req.assetType === "ASSET_TYPE_UC_TABLE" &&
      link.mock.calls.filter(([r]) => r.assetType === "ASSET_TYPE_UC_TABLE")
        .length === 1
    )
      throw new ConnectError("Table refused", Code.PermissionDenied);
    return {
      assetLink: {
        name: "links/l",
        assetType: req.assetType,
        assetId: req.assetId,
      },
    };
  });
  renderWithProviders(<SnippetPromotion snippetId="s1" />, {
    rpc: {
      snippets: {
        listSnippets: () => ({ snippets: [] }),
        getSnippet: () => ({ snippet }),
      },
      domains: { listDomains: () => ({ domains: [domain] }) },
      pages: { createPage: create, createPageAssetLink: link },
    },
  });
  await screen.findByLabelText("Name");
  await userEvent.click(screen.getByRole("button", { name: "Save" }));
  const alert = await screen.findByRole("alert");
  expect(alert).toHaveFocus();
  expect(alert).toHaveTextContent("main.finance.trips");
  expect(alert).toHaveTextContent("Table refused");
  expect(screen.getByRole("link", { name: "Go to draft" })).toHaveAttribute(
    "href",
    "/pages/p1",
  );
  expect(navigateMock).not.toHaveBeenCalled();
  await userEvent.click(
    screen.getByRole("button", { name: "Retry failed links" }),
  );
  await waitFor(() => expect(navigateMock).toHaveBeenCalled());
  expect(create).toHaveBeenCalledTimes(1);
  expect(link).toHaveBeenCalledTimes(3);
});

it("distinguishes a failed admin probe from a non-admin and offers retry", async () => {
  const probe = vi
    .fn()
    .mockImplementationOnce(() => {
      throw new ConnectError("Unavailable", Code.Unavailable);
    })
    .mockReturnValue({ snippets: [] });
  renderWithProviders(<Sources />, {
    rpc: {
      snippets: { listSnippets: probe },
      knowledge: { listKnowledgeSources: () => ({ sources: [] }) },
    },
  });
  expect(await screen.findByRole("alert")).toHaveTextContent("Unavailable");
  expect(
    screen.queryByText("Only metastore admins can view sources"),
  ).not.toBeInTheDocument();
  await userEvent.click(screen.getByRole("button", { name: "Try again" }));
  expect(await screen.findByText("No sources.")).toBeInTheDocument();
});

it("stores picker resource names in URL search", async () => {
  renderWithProviders(<Snippets />, {
    rpc: {
      snippets: { listSnippets: () => ({ snippets: [] }) },
      knowledge: { listKnowledgeSources: () => ({ sources: [source] }) },
      domains: { listDomains: () => ({ domains: [domain] }) },
    },
  });
  await userEvent.click(
    await screen.findByRole("combobox", { name: "Source" }),
  );
  await userEvent.click(await screen.findByRole("option", { name: "Wiki" }));
  await userEvent.click(screen.getByRole("combobox", { name: "Domain" }));
  await userEvent.click(await screen.findByRole("option", { name: "finance" }));
  await userEvent.type(screen.getByLabelText("Table"), "main.finance.trips");
  await userEvent.click(screen.getByRole("button", { name: "Apply filters" }));
  expect(navigateMock).toHaveBeenCalledWith({
    to: "/snippets",
    search: {
      source: "sources/wiki",
      domain: "domains/finance",
      table: "main.finance.trips",
    },
  });
});

it("retains a draft and reports an unsupported snippet link", async () => {
  const unusual = {
    ...snippet,
    assetLinks: [
      {
        category: "RELATED_ASSETS",
        assetType: "FUTURE_ASSET",
        assetId: "other",
      },
    ],
  };
  renderWithProviders(<SnippetPromotion snippetId="s1" />, {
    rpc: {
      snippets: {
        listSnippets: () => ({ snippets: [] }),
        getSnippet: () => ({ snippet: unusual }),
      },
      domains: { listDomains: () => ({ domains: [domain] }) },
      pages: {
        createPage: () => ({
          page: {
            name: "pages/p1",
            domain: domain.name,
            displayName: "Travel",
          },
        }),
      },
    },
  });
  await screen.findByLabelText("Name");
  await userEvent.click(screen.getByRole("button", { name: "Save" }));
  expect(await screen.findByRole("alert")).toHaveTextContent("Not copied");
  expect(screen.getByRole("alert")).toHaveTextContent("other");
  expect(
    screen.queryByRole("button", { name: "Retry failed links" }),
  ).not.toBeInTheDocument();
  expect(screen.getByRole("link", { name: "Go to draft" })).toHaveAttribute(
    "href",
    "/pages/p1",
  );
  expect(navigateMock).not.toHaveBeenCalled();
});

it("reports and retries a failed source-name lookup without hiding snippet detail", async () => {
  const sources = vi
    .fn()
    .mockImplementationOnce(() => {
      throw new ConnectError("Source unavailable", Code.Unavailable);
    })
    .mockReturnValue({ sources: [source] });
  renderWithProviders(<Snippets />, {
    rpc: {
      snippets: {
        listSnippets: (r) =>
          r.page?.maxResults === 1 ? { snippets: [] } : { snippets: [snippet] },
        getSnippet: () => ({ snippet }),
      },
      knowledge: { listKnowledgeSources: sources },
      domains: { listDomains: () => ({ domains: [domain] }) },
    },
  });
  await userEvent.click(await screen.findByRole("button", { name: "Travel" }));
  expect(await screen.findByText("article-1")).toBeInTheDocument();
  expect(await screen.findByRole("alert")).toHaveTextContent(
    "Source unavailable",
  );
  await userEvent.click(
    screen.getByRole("button", { name: "Retry source names" }),
  );
  expect(
    await within(
      screen.getByRole("region", { name: "Snippet detail" }),
    ).findByText("Wiki"),
  ).toBeInTheDocument();
});

it("shows raw snippet Markdown with preserved whitespace", async () => {
  const raw = { ...snippet, body: "# Heading\n\n**bold**  text" };
  renderWithProviders(<Snippets />, {
    rpc: {
      snippets: {
        listSnippets: (r) =>
          r.page?.maxResults === 1 ? { snippets: [] } : { snippets: [raw] },
        getSnippet: () => ({ snippet: raw }),
      },
      knowledge: { listKnowledgeSources: () => ({ sources: [] }) },
    },
  });
  await userEvent.click(await screen.findByRole("button", { name: "Travel" }));
  const body = await screen.findByText(raw.body, {
    exact: true,
    normalizer: (text) => text,
  });
  expect(body.tagName).toBe("PRE");
  expect(body).toHaveClass("whitespace-pre-wrap", "[overflow-wrap:anywhere]");
});

it("requires choosing a domain when the snippet has none", async () => {
  renderWithProviders(<SnippetPromotion snippetId="s1" />, {
    rpc: {
      snippets: {
        listSnippets: () => ({ snippets: [] }),
        getSnippet: () => ({ snippet: { ...snippet, domains: [] } }),
      },
      domains: { listDomains: () => ({ domains: [domain] }) },
    },
  });
  await screen.findByLabelText("Name");
  expect(screen.getByRole("button", { name: "Save" })).toBeDisabled();
  await userEvent.click(screen.getByRole("combobox", { name: "Domain" }));
  await userEvent.click(await screen.findByRole("option", { name: "finance" }));
  expect(screen.getByRole("button", { name: "Save" })).toBeEnabled();
});

it("prefills and saves comma-containing synonyms as separate values", async () => {
  const create = vi.fn(() => ({
    page: { name: "pages/p1", domain: domain.name, displayName: "Travel" },
  }));
  renderWithProviders(<SnippetPromotion snippetId="s1" />, {
    rpc: {
      snippets: {
        listSnippets: () => ({ snippets: [] }),
        getSnippet: () => ({
          snippet: { ...snippet, synonyms: ["North, South", "Trips"] },
        }),
      },
      domains: { listDomains: () => ({ domains: [domain] }) },
      pages: { createPage: create },
    },
  });
  expect(await screen.findByLabelText("Synonyms (one per line)")).toHaveValue(
    "North, South\nTrips",
  );
  expect(screen.queryByRole("note")).not.toBeInTheDocument();
  await userEvent.click(screen.getByRole("button", { name: "Save" }));
  await waitFor(() =>
    expect(create).toHaveBeenCalledWith(
      expect.objectContaining({ synonyms: ["North, South", "Trips"] }),
      expect.anything(),
    ),
  );
});

it("creates a draft with no links after the user selects a domain", async () => {
  const create = vi.fn(() => ({
    page: { name: "pages/p1", domain: domain.name, displayName: "Travel" },
  }));
  const link = vi.fn(() => ({}));
  renderWithProviders(<SnippetPromotion snippetId="s1" />, {
    rpc: {
      snippets: {
        listSnippets: () => ({ snippets: [] }),
        getSnippet: () => ({
          snippet: { ...snippet, domains: [], assetLinks: [] },
        }),
      },
      domains: { listDomains: () => ({ domains: [domain] }) },
      pages: { createPage: create, createPageAssetLink: link },
    },
  });
  await userEvent.click(
    await screen.findByRole("combobox", { name: "Domain" }),
  );
  await userEvent.click(await screen.findByRole("option", { name: "finance" }));
  await userEvent.click(screen.getByRole("button", { name: "Save" }));
  await waitFor(() =>
    expect(navigateMock).toHaveBeenCalledWith(
      expect.objectContaining({ to: "/pages/$page", params: { page: "p1" } }),
    ),
  );
  expect(create).toHaveBeenCalledWith(
    expect.objectContaining({ state: PageState.DRAFT, domain: domain.name }),
    expect.anything(),
  );
  expect(link).not.toHaveBeenCalled();
});

it("keeps the created draft panel while navigation waits after retry", async () => {
  let finishNavigation: (() => void) | undefined;
  navigateMock.mockImplementationOnce(
    () =>
      new Promise<void>((resolve) => {
        finishNavigation = resolve;
      }),
  );
  const link = vi
    .fn()
    .mockImplementationOnce(() => {
      throw new ConnectError("Temporarily unavailable", Code.Unavailable);
    })
    .mockReturnValue({});
  renderWithProviders(<SnippetPromotion snippetId="s1" />, {
    rpc: {
      snippets: {
        listSnippets: () => ({ snippets: [] }),
        getSnippet: () => ({
          snippet: { ...snippet, assetLinks: [snippet.assetLinks[0]] },
        }),
      },
      domains: { listDomains: () => ({ domains: [domain] }) },
      pages: {
        createPage: () => ({
          page: {
            name: "pages/p1",
            domain: domain.name,
            displayName: "Travel",
          },
        }),
        createPageAssetLink: link,
      },
    },
  });
  await screen.findByLabelText("Name");
  await userEvent.click(screen.getByRole("button", { name: "Save" }));
  await userEvent.click(
    await screen.findByRole("button", { name: "Retry failed links" }),
  );
  await waitFor(() => expect(navigateMock).toHaveBeenCalled());
  expect(
    screen.queryByRole("button", { name: "Save" }),
  ).not.toBeInTheDocument();
  expect(screen.getByRole("link", { name: "Go to draft" })).toHaveAttribute(
    "href",
    "/pages/p1",
  );
  await act(async () => {
    finishNavigation?.();
  });
});

it("retries API failures while retaining unsupported links as not copied", async () => {
  const link = vi
    .fn()
    .mockImplementationOnce(() => {
      throw new ConnectError("Retry later", Code.Unavailable);
    })
    .mockReturnValue({});
  const mixed = {
    ...snippet,
    assetLinks: [
      snippet.assetLinks[0],
      { category: "SOURCE", assetType: "FUTURE_ASSET", assetId: "other" },
    ],
  };
  renderWithProviders(<SnippetPromotion snippetId="s1" />, {
    rpc: {
      snippets: {
        listSnippets: () => ({ snippets: [] }),
        getSnippet: () => ({ snippet: mixed }),
      },
      domains: { listDomains: () => ({ domains: [domain] }) },
      pages: {
        createPage: () => ({
          page: {
            name: "pages/p1",
            domain: domain.name,
            displayName: "Travel",
          },
        }),
        createPageAssetLink: link,
      },
    },
  });
  await screen.findByLabelText("Name");
  await userEvent.click(screen.getByRole("button", { name: "Save" }));
  expect(await screen.findByRole("alert")).toHaveTextContent("Retry later");
  expect(screen.getByRole("alert")).toHaveTextContent("Not copied");
  await userEvent.click(
    screen.getByRole("button", { name: "Retry failed links" }),
  );
  await waitFor(() =>
    expect(
      screen.queryByRole("button", { name: "Retry failed links" }),
    ).not.toBeInTheDocument(),
  );
  expect(screen.getByRole("alert")).toHaveTextContent("other: Not copied");
  expect(link).toHaveBeenCalledTimes(2);
  expect(navigateMock).not.toHaveBeenCalled();
  expect(screen.getByRole("link", { name: "Go to draft" })).toHaveAttribute(
    "href",
    "/pages/p1",
  );
});

it("retains the draft link if navigation fails after creation", async () => {
  navigateMock.mockRejectedValueOnce(new Error("Could not navigate"));
  renderWithProviders(<SnippetPromotion snippetId="s1" />, {
    rpc: {
      snippets: {
        listSnippets: () => ({ snippets: [] }),
        getSnippet: () => ({ snippet: { ...snippet, assetLinks: [] } }),
      },
      domains: { listDomains: () => ({ domains: [domain] }) },
      pages: {
        createPage: () => ({
          page: {
            name: "pages/p1",
            domain: domain.name,
            displayName: "Travel",
          },
        }),
      },
    },
  });
  await screen.findByLabelText("Name");
  await userEvent.click(screen.getByRole("button", { name: "Save" }));
  expect(await screen.findByRole("alert")).toHaveTextContent(
    "Could not navigate",
  );
  expect(screen.getByRole("link", { name: "Go to draft" })).toHaveAttribute(
    "href",
    "/pages/p1",
  );
  expect(
    screen.queryByRole("button", { name: "Save" }),
  ).not.toBeInTheDocument();
});

it("keeps standard page chrome and offers Snippets when the source snippet is gone", async () => {
  renderWithProviders(<SnippetPromotion snippetId="missing" />, {
    rpc: {
      snippets: {
        listSnippets: () => ({ snippets: [] }),
        getSnippet: () => {
          throw new ConnectError("Snippet not found", Code.NotFound);
        },
      },
    },
  });

  expect(
    await screen.findByRole("heading", { name: "New page" }),
  ).toBeInTheDocument();
  expect(screen.getByRole("link", { name: "Pages" })).toHaveAttribute(
    "href",
    "/pages",
  );
  expect(screen.getByRole("alert")).toHaveTextContent("Snippet not found");
  expect(
    screen.getByRole("link", { name: "Back to Snippets" }),
  ).toHaveAttribute("href", "/snippets");
});

it("uses the snippet resource name when its display name is absent", async () => {
  const unnamed = { name: "snippets/s1" };
  renderWithProviders(<Snippets />, {
    rpc: {
      snippets: {
        listSnippets: (request) =>
          request.page?.maxResults === 1
            ? { snippets: [] }
            : { snippets: [unnamed] },
        getSnippet: () => ({ snippet: unnamed }),
      },
      knowledge: { listKnowledgeSources: () => ({ sources: [] }) },
      domains: { listDomains: () => ({ domains: [] }) },
    },
  });
  await userEvent.click(
    await screen.findByRole("button", { name: "snippets/s1" }),
  );
  expect(
    await screen.findByRole("heading", { name: "snippets/s1" }),
  ).toBeInTheDocument();
});
