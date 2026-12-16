import { beforeEach, describe, expect, it, vi } from "vitest";
import { screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { toJson } from "@bufbuild/protobuf";
import {
  PageState,
  CreatePageRequestSchema,
  UpdatePageRequestSchema,
} from "@/gen/uc/v1/page_pb";
import { Code, ConnectError } from "@connectrpc/connect";

vi.mock("@tanstack/react-router", () => import("@/test/tanstack-router-mock"));

const { toastSuccess } = vi.hoisted(() => ({ toastSuccess: vi.fn() }));
vi.mock("sonner", async (importOriginal) => {
  const actual = await importOriginal<typeof import("sonner")>();
  return { ...actual, toast: { ...actual.toast, success: toastSuccess } };
});

import {
  makeQueryClient,
  renderWithProviders,
  type RpcHandlers,
} from "@/test/providers";
import { navigateMock, setLocationState } from "@/test/tanstack-router-mock";
import { typedPageRpc, type FakePage } from "@/test/typedPageFakes";
import KnowledgePanel from "@/components/KnowledgePanel";
import PageNew from "@/pages/PageNew";
import PageDetails, { parsePageDetailsSearch } from "@/pages/PageDetails";
import PagesList, { parsePageSearch } from "@/pages/PagesList";

const newPageValues = {
  displayName: "Travel policy",
  description: "",
  synonyms: ["Business travel"],
  body: "",
  domain: "domains/finance",
  pageType: "DEFAULT",
};
const page = {
  name: "pages/travel",
  domain: "domains/finance",
  displayName: "Travel policy",
  body: "Book economy flights.",
  description: "Travel rules",
  synonyms: ["Business travel"],
  state: PageState.DRAFT,
};
const baseRpc: RpcHandlers = {
  domains: {
    listDomains: () => ({
      domains: [
        { name: "domains/zebra", domainId: "zebra" },
        { name: "domains/finance", domainId: "finance" },
      ],
    }),
  },
  pages: {
    getPage: () => ({ page }),
    listPageAssetLinks: () => ({ assetLinks: [] }),
  },
};

beforeEach(() => {
  navigateMock.mockClear();
  setLocationState(undefined);
  toastSuccess.mockClear();
});

describe("page screens", () => {
  it("shows scoped collision on the pages list", async () => {
    const customer: FakePage = {
      id: "11111111-1111-4111-8111-111111111111",
      displayName: "Customer",
      pageType: "CLASS",
      description: "A customer",
    };
    const property: FakePage = {
      id: "email",
      displayName: "Email",
      pageType: "PROPERTY",
      appliesTo: `pages/${customer.id}`,
      datatype: "STRING",
      state: PageState.DRAFT,
    };
    const fake = typedPageRpc({ pages: [customer, property] });
    renderWithProviders(<PagesList />, {
      rpc: {
        pages: {
          ...fake.pages,
          updatePage: () => {
            throw new ConnectError(
              "A published page already has the name: Email",
              Code.AlreadyExists,
            );
          },
        },
      },
    });
    const row = (await screen.findByRole("link", { name: /Email/ })).closest(
      "tr",
    )!;
    await screen.findByRole("link", { name: "Email · Customer" });
    await userEvent.click(within(row).getByRole("button", { name: "Publish" }));
    expect(await within(row).findByRole("alert")).toHaveTextContent(
      "Customer already has a property named Email.",
    );
  });
  it("confirms page creation and resets the app scroll container", async () => {
    renderWithProviders(
      <main>
        <PageNew initialValues={newPageValues} />
      </main>,
      {
        rpc: {
          ...baseRpc,
          pages: { ...baseRpc.pages, createPage: () => ({ page }) },
        },
      },
    );
    const main = screen.getByRole("main");
    await screen.findByLabelText("Name");
    main.scrollTop = 400;

    await userEvent.click(screen.getByRole("button", { name: "Save" }));
    await waitFor(() => expect(navigateMock).toHaveBeenCalled());

    expect(toastSuccess).toHaveBeenCalledWith("Page created");
    expect(main.scrollTop).toBe(0);
  });

  it("publish_sends_state_only", async () => {
    const requests: unknown[] = [];
    let current = page;
    renderWithProviders(<PageDetails pageId="travel" />, {
      rpc: {
        pages: {
          ...baseRpc.pages,
          getPage: () => ({ page: current }),
          updatePage: (request) => {
            requests.push(toJson(UpdatePageRequestSchema, request));
            current = { ...page, state: request.state! };
            return { page: current };
          },
        },
      },
    });
    await userEvent.click(
      await screen.findByRole("button", { name: "Publish" }),
    );
    expect(requests).toEqual([
      { pageId: "travel", state: "PAGE_STATE_PUBLISHED" },
    ]);
    expect(await screen.findByText("Published")).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Unpublish" }));
    await screen.findByText("Draft");
    expect(requests[1]).toEqual({
      pageId: "travel",
      state: "PAGE_STATE_DRAFT",
    });
  });

  it("returns focus to the heading and confirms keyboard publish actions", async () => {
    let current = page;
    renderWithProviders(<PageDetails pageId="travel" />, {
      rpc: {
        pages: {
          ...baseRpc.pages,
          getPage: () => ({ page: current }),
          updatePage: (request) => {
            current = { ...page, state: request.state! };
            return { page: current };
          },
        },
      },
    });
    const heading = await screen.findByRole("heading", {
      name: "Travel policy",
    });

    for (const [action, message] of [
      ["Publish", "Page published"],
      ["Unpublish", "Page unpublished"],
    ]) {
      const button = screen.getByRole("button", { name: action });
      for (let i = 0; i < 20 && document.activeElement !== button; i++) {
        await userEvent.tab();
      }
      expect(document.activeElement).toBe(button);
      await userEvent.keyboard("{Enter}");
      await waitFor(() => expect(document.activeElement).toBe(heading));
      await waitFor(() => expect(toastSuccess).toHaveBeenCalledWith(message));
    }
    expect(toastSuccess.mock.calls.map(([message]) => message)).toEqual([
      "Page published",
      "Page unpublished",
    ]);
  });

  it("display_name_over_200_is_blocked_client_side", async () => {
    const createPage = vi.fn(() => ({ page }));
    renderWithProviders(<PageNew />, {
      rpc: { ...baseRpc, pages: { createPage } },
    });
    const name = await screen.findByLabelText("Name");
    await userEvent.type(name, "a".repeat(201));
    await userEvent.click(screen.getByRole("combobox", { name: "Domain" }));
    await userEvent.click(screen.getByRole("option", { name: "finance" }));
    expect(screen.getByRole("button", { name: "Save" })).toBeDisabled();
    expect(createPage).not.toHaveBeenCalled();
    await userEvent.type(name, "{backspace}");
    expect(screen.getByRole("button", { name: "Save" })).toBeEnabled();
  }, 15_000);

  it("lists drafts by descending update time", async () => {
    renderWithProviders(<PagesList />, {
      rpc: {
        pages: {
          listPages: () => ({
            pages: [
              {
                ...page,
                name: "pages/oldest",
                displayName: "Oldest",
                updateTime: "2026-01-01T00:00:00Z",
              },
              {
                ...page,
                name: "pages/newest",
                displayName: "Newest",
                updateTime: "2026-01-03T00:00:00Z",
              },
              {
                ...page,
                name: "pages/middle",
                displayName: "Middle",
                updateTime: "2026-01-02T00:00:00Z",
              },
            ],
          }),
        },
      },
    });
    const rows = await screen.findAllByRole("row");
    expect(
      rows
        .slice(1)
        .map((row) => within(row).getAllByRole("link")[0].textContent),
    ).toEqual(["Newest", "Middle", "Oldest"]);
  });

  it("review_queue_lists_drafts", async () => {
    const filters: unknown[] = [];
    let state = PageState.DRAFT;
    renderWithProviders(<PagesList />, {
      rpc: {
        pages: {
          listPages: (request) => {
            filters.push({ domain: request.domain, state: request.state });
            return {
              pages: state === request.state ? [{ ...page, state }] : [],
            };
          },
          updatePage: (request) => {
            state = request.state!;
            return { page: { ...page, state } };
          },
        },
      },
    });
    expect(
      await screen.findByRole("link", { name: "Travel policy" }),
    ).toHaveAttribute("href", "/pages/travel");
    expect(filters).toContainEqual({
      domain: undefined,
      state: PageState.DRAFT,
    });
    expect(screen.getByRole("cell", { name: "Draft" })).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Publish" }));
    expect(await screen.findByText("No pages.")).toBeInTheDocument();
    expect(toastSuccess).toHaveBeenCalledWith("Page published");
    expect(navigateMock).toHaveBeenCalledWith({
      to: "/pages/$page",
      params: { page: "travel" },
    });
  });

  it("allows editing a page without consulting an old sync source", async () => {
    const sourceRead = vi.fn(() => ({
      source: { name: "sources/policies", displayName: "Policies" },
    }));
    renderWithProviders(<PageDetails pageId="travel" />, {
      rpc: {
        pages: {
          ...baseRpc.pages,
          getPage: () => ({ page: { ...page, source: "sources/policies" } }),
        },
        knowledge: { getKnowledgeSource: sourceRead },
      },
    });
    expect(
      await screen.findByRole("button", { name: "Edit" }),
    ).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Delete" })).toBeInTheDocument();
    expect(screen.queryByText(/Synced from/)).not.toBeInTheDocument();
    expect(sourceRead).not.toHaveBeenCalled();
  });

  it("wraps long unbroken page body and synonym text", async () => {
    const longText = "x".repeat(200);
    renderWithProviders(<PageDetails pageId="travel" />, {
      rpc: {
        pages: {
          ...baseRpc.pages,
          getPage: () => ({
            page: { ...page, body: longText, synonyms: [longText] },
          }),
        },
      },
    });

    const body = await screen.findByText(longText, { selector: "pre" });
    const synonyms = screen.getByText(longText, { selector: "p" });
    expect(body).toHaveClass("whitespace-pre-wrap", "[overflow-wrap:anywhere]");
    expect(body).not.toHaveClass("break-words");
    expect(synonyms).toHaveClass("[overflow-wrap:anywhere]");
    expect(synonyms).not.toHaveClass("break-words");
  });

  it("links the new page breadcrumb back to pages", async () => {
    renderWithProviders(<PageNew />, { rpc: baseRpc });
    expect(
      await screen.findByRole("heading", { name: "New page" }),
    ).toBeInTheDocument();
    expect(screen.getByRole("link", { name: "Pages" })).toHaveAttribute(
      "href",
      "/pages",
    );
    const breadcrumb = screen.getByRole("navigation", {
      name: "breadcrumb",
    });
    expect(
      within(breadcrumb)
        .getAllByRole("listitem")
        .map((item) => item.textContent),
    ).toEqual(["Pages", "New page"]);
    const leaf = within(breadcrumb).getByText("New page");
    expect(leaf).toHaveAttribute("aria-current", "page");
    expect(leaf).not.toHaveAttribute("href");
  });

  it("links the page details breadcrumb back to pages", async () => {
    renderWithProviders(<PageDetails pageId="travel" />, { rpc: baseRpc });
    expect(
      await screen.findByRole("heading", { name: "Travel policy" }),
    ).toBeInTheDocument();
    expect(screen.getByRole("link", { name: "Pages" })).toHaveAttribute(
      "href",
      "/pages",
    );
    const breadcrumb = screen.getByRole("navigation", {
      name: "breadcrumb",
    });
    expect(
      within(breadcrumb)
        .getAllByRole("listitem")
        .map((item) => item.textContent),
    ).toEqual(["Pages", "Travel policy"]);
    const leaf = within(breadcrumb).getByText("Travel policy");
    expect(leaf).toHaveAttribute("aria-current", "page");
    expect(leaf).not.toHaveAttribute("href");
  });

  it("uses a neutral page title and breadcrumb when the page is unavailable", async () => {
    renderWithProviders(<PageDetails pageId="no-such-page" />, {
      rpc: {
        pages: {
          getPage: () => {
            throw new ConnectError("Page not found", Code.NotFound);
          },
        },
      },
    });

    expect(await screen.findByRole("alert")).toHaveTextContent(
      "Page not found",
    );
    expect(screen.queryByRole("button", { name: "Try again" })).toBeNull();
    expect(screen.getByRole("heading", { name: "Page" })).toBeInTheDocument();
    const breadcrumb = screen.getByRole("navigation", {
      name: "breadcrumb",
    });
    expect(
      within(breadcrumb)
        .getAllByRole("listitem")
        .map((item) => item.textContent),
    ).toEqual(["Pages", "Page"]);
    expect(screen.queryByText("no-such-page", { exact: true })).toBeNull();
  });
});

describe("page editing and failures", () => {
  it("confirms a saved page and resets the app scroll container", async () => {
    renderWithProviders(
      <main>
        <PageDetails pageId="travel" />
      </main>,
      { rpc: baseRpc },
    );
    const main = screen.getByRole("main");
    await screen.findByRole("heading", { name: "Travel policy" });
    main.scrollTop = 400;

    await userEvent.click(screen.getByRole("button", { name: "Edit" }));
    await userEvent.click(screen.getByRole("button", { name: "Save" }));

    expect(toastSuccess).toHaveBeenCalledWith("Page saved");
    expect(main.scrollTop).toBe(0);
    expect(screen.getByRole("button", { name: "Edit" })).toBeInTheDocument();
  });

  it("keeps a failed save in the editor without confirmation or scrolling", async () => {
    renderWithProviders(
      <main>
        <PageDetails pageId="travel" />
      </main>,
      {
        rpc: {
          ...baseRpc,
          pages: {
            ...baseRpc.pages,
            updatePage: () => {
              throw new ConnectError("save failed", Code.PermissionDenied);
            },
          },
        },
      },
    );
    const main = screen.getByRole("main");
    await screen.findByRole("heading", { name: "Travel policy" });
    main.scrollTop = 400;

    await userEvent.click(screen.getByRole("button", { name: "Edit" }));
    await userEvent.click(screen.getByRole("button", { name: "Save" }));

    expect(await screen.findByRole("alert")).toHaveTextContent("save failed");
    expect(screen.getByRole("button", { name: "Save" })).toBeInTheDocument();
    expect(toastSuccess).not.toHaveBeenCalled();
    expect(main.scrollTop).toBe(400);
  });

  it("returns focus to the heading when canceling after a failed save", async () => {
    renderWithProviders(<PageDetails pageId="travel" />, {
      rpc: {
        ...baseRpc,
        pages: {
          ...baseRpc.pages,
          updatePage: () => {
            throw new ConnectError("save failed", Code.Unavailable);
          },
        },
      },
    });
    const heading = await screen.findByRole("heading", {
      name: "Travel policy",
    });

    await userEvent.click(screen.getByRole("button", { name: "Edit" }));
    await userEvent.click(screen.getByRole("button", { name: "Save" }));
    expect(await screen.findByRole("alert")).toHaveTextContent("save failed");

    await userEvent.click(screen.getByRole("button", { name: "Cancel" }));
    await waitFor(() => expect(heading).toHaveFocus());
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();
  });

  it("keeps keyboard focus in the editor after Edit and returns it to the heading on Save and Cancel", async () => {
    renderWithProviders(
      <main>
        <PageDetails pageId="travel" />
      </main>,
      { rpc: baseRpc },
    );
    const heading = await screen.findByRole("heading", {
      name: "Travel policy",
    });
    expect(heading).toHaveAttribute("tabindex", "-1");

    // Tab to Edit and activate it with the keyboard.
    const edit = screen.getByRole("button", { name: "Edit" });
    for (let i = 0; i < 20 && document.activeElement !== edit; i++) {
      await userEvent.tab();
    }
    expect(document.activeElement).toBe(edit);
    await userEvent.keyboard("{Enter}");

    const name = screen.getByLabelText("Name");
    await waitFor(() => expect(document.activeElement).toBe(name));

    await userEvent.click(screen.getByRole("button", { name: "Save" }));
    await waitFor(() => expect(document.activeElement).toBe(heading));

    await userEvent.click(screen.getByRole("button", { name: "Edit" }));
    await userEvent.click(screen.getByRole("button", { name: "Cancel" }));
    await waitFor(() => expect(document.activeElement).toBe(heading));
  });

  it("returns focus to the failure message after a failed save", async () => {
    let failSave!: () => void;
    renderWithProviders(
      <main>
        <PageDetails pageId="travel" />
      </main>,
      {
        rpc: {
          ...baseRpc,
          pages: {
            ...baseRpc.pages,
            updatePage: () =>
              new Promise((_, reject) => {
                failSave = () =>
                  reject(
                    new ConnectError("save failed", Code.PermissionDenied),
                  );
              }),
          },
        },
      },
    );
    await screen.findByRole("heading", { name: "Travel policy" });
    await userEvent.click(screen.getByRole("button", { name: "Edit" }));
    await userEvent.click(screen.getByRole("button", { name: "Save" }));
    // A real browser moves focus to <body> when the Save button becomes
    // disabled mid-request; happy-dom keeps it on the disabled button and
    // ignores blur() there, so move it to <body> to emulate that while the
    // request is still in flight.
    document.body.focus();
    expect(document.activeElement).toBe(document.body);

    failSave();
    const alert = await screen.findByRole("alert");
    await waitFor(() => expect(document.activeElement).toBe(alert));
    expect(alert).toHaveTextContent("save failed");
  });

  it("asks the created page for heading focus when navigating to it", async () => {
    renderWithProviders(
      <main>
        <PageNew initialValues={newPageValues} />
      </main>,
      {
        rpc: {
          ...baseRpc,
          pages: { ...baseRpc.pages, createPage: () => ({ page }) },
        },
      },
    );
    await screen.findByLabelText("Name");
    await userEvent.click(screen.getByRole("button", { name: "Save" }));
    await waitFor(() => expect(navigateMock).toHaveBeenCalled());
    expect(navigateMock).toHaveBeenCalledWith({
      to: "/pages/$page",
      params: { page: "travel" },
      state: { focusHeading: true },
    });
  });

  it("focuses the heading on mount when the navigation state asks for it", async () => {
    setLocationState({ focusHeading: true });
    renderWithProviders(<PageDetails pageId="travel" />, { rpc: baseRpc });
    const heading = await screen.findByRole("heading", {
      name: "Travel policy",
    });
    expect(document.activeElement).toBe(heading);
  });

  it("does not move focus on a plain page load", async () => {
    renderWithProviders(<PageDetails pageId="travel" />, { rpc: baseRpc });
    await screen.findByRole("heading", { name: "Travel policy" });
    expect(document.activeElement).toBe(document.body);
  });

  it("edit_clears_synonyms_with_an_explicit_wrapper", async () => {
    let current = page;
    const requests: unknown[] = [];
    renderWithProviders(<PageDetails pageId="travel" />, {
      rpc: {
        pages: {
          ...baseRpc.pages,
          getPage: () => ({ page: current }),
          updatePage: (request) => {
            requests.push(toJson(UpdatePageRequestSchema, request));
            current = {
              ...page,
              displayName: request.displayName!,
              body: request.body!,
              description: request.description!,
              synonyms: request.synonyms!.values,
            };
            return { page: current };
          },
        },
      },
    });
    await userEvent.click(await screen.findByRole("button", { name: "Edit" }));
    expect(
      screen.queryByRole("combobox", { name: "Domain" }),
    ).not.toBeInTheDocument();
    await userEvent.clear(screen.getByLabelText("Synonyms (one per line)"));
    await userEvent.clear(screen.getByLabelText("Name"));
    await userEvent.type(screen.getByLabelText("Name"), "Travel rules");
    await userEvent.clear(screen.getByLabelText("Description"));
    await userEvent.type(screen.getByLabelText("Body"), " Bring receipts.");
    await userEvent.click(screen.getByRole("button", { name: "Save" }));
    expect(
      await screen.findByRole("heading", { name: "Travel rules" }),
    ).toBeInTheDocument();
    expect(requests).toEqual([
      {
        pageId: "travel",
        displayName: "Travel rules",
        description: "",
        body: "Book economy flights. Bring receipts.",
        synonyms: {},
      },
    ]);
    await userEvent.click(screen.getByRole("button", { name: "Edit" }));
    await userEvent.type(screen.getByLabelText("Name"), " not saved");
    await userEvent.click(screen.getByRole("button", { name: "Cancel" }));
    expect(
      screen.getByRole("heading", { name: "Travel rules" }),
    ).toBeInTheDocument();
    expect(requests).toHaveLength(1);
  });

  it("delete_requires_confirmation_and_navigates_to_review_queue", async () => {
    const ids: string[] = [];
    renderWithProviders(<PageDetails pageId="travel" />, {
      rpc: {
        pages: {
          ...baseRpc.pages,
          deletePage: (request) => {
            ids.push(request.pageId);
            return {};
          },
        },
      },
    });
    await userEvent.click(
      await screen.findByRole("button", { name: "Delete", exact: true }),
    );
    expect(
      screen.getByRole("button", { name: "Delete permanently" }),
    ).toBeDisabled();
    await userEvent.type(
      screen.getByRole("textbox", { name: "Enter Travel policy to confirm" }),
      "Travel policy",
    );
    await userEvent.click(
      screen.getByRole("button", { name: "Delete permanently" }),
    );
    await waitFor(() =>
      expect(navigateMock).toHaveBeenCalledWith({
        to: "/pages",
        search: { state: "DRAFT" },
      }),
    );
    expect(ids).toEqual(["travel"]);
  });

  it("asset_links_are_grouped_paged_and_navigable", async () => {
    const requests: unknown[] = [];
    renderWithProviders(<PageDetails pageId="travel" />, {
      rpc: {
        pages: {
          ...baseRpc.pages,
          listPageAssetLinks: (request) => {
            requests.push({
              category: request.category,
              token: request.page?.pageToken,
            });
            if (request.category === "SOURCE")
              return {
                assetLinks: [
                  {
                    name: "url",
                    assetType: "ASSET_TYPE_EXTERNAL_URL",
                    assetId: "https://example.org/travel",
                  },
                ],
              };
            if (request.page?.pageToken)
              return {
                assetLinks: [
                  {
                    name: "page",
                    assetType: "ASSET_TYPE_ACCOUNT_PAGE",
                    assetId: "receipts",
                  },
                ],
              };
            return {
              assetLinks: [
                {
                  name: "table",
                  assetType: "ASSET_TYPE_UC_TABLE",
                  assetId: "main.finance.expenses",
                },
              ],
              page: { nextPageToken: "next" },
            };
          },
        },
      },
    });
    expect(
      await screen.findByRole("link", { name: "receipts" }),
    ).toHaveAttribute("href", "/pages/receipts");
    expect(
      screen.getByRole("link", { name: "main.finance.expenses" }),
    ).toHaveAttribute("href", "/catalog/main/finance/table/expenses");
    expect(
      screen.getByRole("link", { name: "https://example.org/travel" }),
    ).toHaveAttribute("rel", "noopener noreferrer");
    expect(screen.getByRole("heading", { name: "Source" })).toBeInTheDocument();
    expect(screen.getAllByText("Source", { exact: true })).toHaveLength(1);
    expect(
      screen.getByRole("heading", { name: "Related assets" }),
    ).toBeInTheDocument();
    expect(requests).toContainEqual({
      category: "RELATED_ASSETS",
      token: "next",
    });
  });

  it("create_failure_preserves_inputs_and_reuses_request_id_for_unchanged_retry", async () => {
    const ids: string[] = [];
    renderWithProviders(<PageNew initialValues={newPageValues} />, {
      rpc: {
        ...baseRpc,
        pages: {
          createPage: (request) => {
            ids.push(request.requestId!);
            throw new ConnectError("Not allowed", Code.PermissionDenied);
          },
        },
      },
    });
    await userEvent.click(await screen.findByRole("button", { name: "Save" }));
    expect(await screen.findByRole("alert")).toHaveTextContent("Not allowed");
    expect(screen.getByLabelText("Name")).toHaveValue("Travel policy");
    await userEvent.click(screen.getByRole("button", { name: "Save" }));
    await waitFor(() => expect(ids).toHaveLength(2));
    expect(ids[0]).toBe(ids[1]);
    expect(navigateMock).not.toHaveBeenCalled();
  });

  it.each(["Name", "Body", "Synonyms (one per line)", "Description", "Domain"])(
    "changing %s rotates the request ID and unchanged retries reuse it",
    async (field) => {
      const ids: string[] = [];
      renderWithProviders(<PageNew initialValues={newPageValues} />, {
        rpc: {
          ...baseRpc,
          pages: {
            createPage: (request) => {
              ids.push(request.requestId!);
              throw new ConnectError("Response lost", Code.Unavailable);
            },
          },
        },
      });
      await userEvent.click(
        await screen.findByRole("button", { name: "Save" }),
      );
      expect(await screen.findByRole("alert")).toHaveTextContent(
        "Response lost",
      );
      if (field === "Domain") {
        await userEvent.click(screen.getByRole("combobox", { name: "Domain" }));
        await userEvent.click(screen.getByRole("option", { name: "zebra" }));
      } else {
        await userEvent.type(screen.getByLabelText(field), " updated");
      }
      await userEvent.click(screen.getByRole("button", { name: "Save" }));
      await waitFor(() => expect(ids).toHaveLength(2));
      expect(ids[0]).not.toBe(ids[1]);
      await waitFor(() =>
        expect(screen.getByRole("button", { name: "Save" })).toBeEnabled(),
      );
      await userEvent.click(screen.getByRole("button", { name: "Save" }));
      await waitFor(() => expect(ids).toHaveLength(3));
      expect(ids[1]).toBe(ids[2]);
      expect(navigateMock).not.toHaveBeenCalled();
    },
  );

  it("publish_failure_keeps_draft_and_focuses_the_refusal_without_a_toast", async () => {
    renderWithProviders(<PageDetails pageId="travel" />, {
      rpc: {
        pages: {
          ...baseRpc.pages,
          updatePage: () => {
            throw new ConnectError("Not allowed", Code.PermissionDenied);
          },
        },
      },
    });
    const publish = await screen.findByRole("button", { name: "Publish" });
    publish.focus();
    await userEvent.keyboard("{Enter}");
    const alert = await screen.findByRole("alert");
    await waitFor(() => expect(document.activeElement).toBe(alert));
    expect(alert).toHaveTextContent("Not allowed");
    expect(screen.getByText("Draft")).toBeInTheDocument();
    expect(screen.queryByText("Published")).not.toBeInTheDocument();
    expect(toastSuccess).not.toHaveBeenCalled();
  });

  it("review_state_filter_round_trips_in_search", async () => {
    const states: unknown[] = [];
    renderWithProviders(<PagesList state="PUBLISHED" />, {
      rpc: {
        pages: {
          listPages: (request) => {
            states.push(request.state);
            return { pages: [{ ...page, state: PageState.PUBLISHED }] };
          },
        },
      },
    });
    expect(
      await screen.findByRole("button", { name: "Unpublish" }),
    ).toBeInTheDocument();
    // The second call is the class-name read beside the names, which carries
    // no state filter.
    expect(states).toEqual([PageState.PUBLISHED, undefined]);
    await userEvent.click(screen.getByRole("combobox", { name: "State" }));
    await userEvent.click(screen.getByRole("option", { name: "Draft" }));
    expect(navigateMock).toHaveBeenCalledWith({
      to: "/pages",
      search: { state: "DRAFT" },
    });
  });

  it("search_validation_defaults_drafts", () => {
    expect(parsePageSearch({})).toEqual({ state: "DRAFT" });
    expect(parsePageSearch({ state: "invalid" })).toEqual({ state: "DRAFT" });
    expect(parsePageSearch({ state: true })).toEqual({ state: "DRAFT" });
    expect(parsePageSearch({ state: 2024 })).toEqual({ state: "DRAFT" });
    expect(parsePageSearch({ state: "PUBLISHED" })).toEqual({
      state: "PUBLISHED",
    });
  });
});

describe("review regressions", () => {
  it("refreshes the knowledge panel after publishing", async () => {
    let published = false;
    renderWithProviders(
      <>
        <KnowledgePanel fullName="main.finance.expenses" />
        <PageDetails pageId="travel" />
      </>,
      {
        rpc: {
          pages: {
            ...baseRpc.pages,
            listPages: () => ({ pages: published ? [page] : [] }),
            listPageAssetLinks: () => ({
              assetLinks: [
                {
                  name: "links/one",
                  assetType: "ASSET_TYPE_UC_TABLE",
                  assetId: "main.finance.expenses",
                },
              ],
            }),
            updatePage: () => {
              published = true;
              return { page: { ...page, state: PageState.PUBLISHED } };
            },
          },
        },
      },
    );
    expect(await screen.findByText("No pages.")).toBeInTheDocument();
    await userEvent.click(
      await screen.findByRole("button", { name: "Publish" }),
    );
    const panel = screen
      .getByRole("heading", { name: "Pages" })
      .closest("section")!;
    expect(
      await within(panel).findByRole("link", { name: "Travel policy" }),
    ).toHaveAttribute("href", "/pages/travel");
  });
  it("shows unknown state without publish actions in the queue", async () => {
    renderWithProviders(<PagesList />, {
      rpc: {
        pages: {
          listPages: () => ({
            pages: [{ ...page, state: PageState.UNSPECIFIED }],
          }),
        },
      },
    });
    expect(await screen.findByText("Unknown")).toBeInTheDocument();
    expect(
      screen.queryByRole("button", { name: /^(Unpublish|Publish)$/ }),
    ).not.toBeInTheDocument();
  });
  it("shows unknown state without publish actions in details", async () => {
    renderWithProviders(<PageDetails pageId="travel" />, {
      rpc: {
        pages: {
          ...baseRpc.pages,
          getPage: () => ({ page: { ...page, state: PageState.UNSPECIFIED } }),
        },
      },
    });
    expect(await screen.findByText("Unknown")).toBeInTheDocument();
    expect(
      screen.queryByRole("button", { name: /^(Unpublish|Publish)$/ }),
    ).not.toBeInTheDocument();
  });
  it("omits blank optional fields when creating a page", async () => {
    const requests: unknown[] = [];
    renderWithProviders(<PageNew initialValues={newPageValues} />, {
      rpc: {
        ...baseRpc,
        pages: {
          createPage: (request) => {
            requests.push(toJson(CreatePageRequestSchema, request));
            return { page };
          },
        },
      },
    });
    await userEvent.click(await screen.findByRole("button", { name: "Save" }));
    await waitFor(() => expect(requests).toHaveLength(1));
    expect(requests[0]).not.toHaveProperty("description");
    expect(requests[0]).not.toHaveProperty("body");
  });
});

describe("typed pages", () => {
  const typedPage = (
    id: string,
    displayName: string,
    pageType?: string,
    state = PageState.DRAFT,
  ) => ({
    name: `pages/${id}`,
    domain: "domains/finance",
    displayName,
    state,
    ...(pageType === undefined ? {} : { pageType }),
  });
  const rowOf = (name: string) =>
    screen.getByRole("link", { name }).closest("tr") as HTMLElement;
  const typeCellOf = (name: string) =>
    within(rowOf(name)).getAllByRole("cell")[1];

  it("types_follow_page_name", async () => {
    renderWithProviders(<PagesList />, {
      rpc: {
        pages: {
          listPages: () => ({
            pages: [
              typedPage("customer", "Customer", "CLASS"),
              typedPage("email", "Email", "PROPERTY"),
              typedPage("reports", "Reports to", "RELATIONSHIP"),
              typedPage("policy", "Policy", "DEFAULT"),
            ],
          }),
        },
      },
    });
    expect(
      await screen.findByRole("link", { name: "Customer" }),
    ).toBeInTheDocument();
    const headers = screen
      .getAllByRole("columnheader")
      .map((header) => header.textContent);
    expect(headers.slice(0, 3)).toEqual(["Name", "Type", "Domain"]);
    expect(within(rowOf("Customer")).getAllByRole("cell")[0]).toHaveTextContent(
      /^Customer$/,
    );
    expect(typeCellOf("Customer")).toHaveTextContent(/^Class$/);
    expect(typeCellOf("Email · Unavailable class")).toHaveTextContent(
      /^Property$/,
    );
    expect(
      typeCellOf("Reports to · Unavailable class → Unavailable class"),
    ).toHaveTextContent(/^Relationship$/);
    expect(typeCellOf("Policy")).toHaveTextContent(/^Default$/);
  });

  it("details_header_shows_type_before_state", async () => {
    renderWithProviders(<PageDetails pageId="customer" />, {
      rpc: {
        pages: {
          getPage: () => ({ page: typedPage("customer", "Customer", "CLASS") }),
          listPageAssetLinks: () => ({ assetLinks: [] }),
        },
      },
    });
    const heading = await screen.findByRole("heading", {
      level: 1,
      name: "Customer",
    });
    expect(heading.nextElementSibling).toHaveTextContent(/^Class$/);
    expect(heading.nextElementSibling?.nextElementSibling).toHaveTextContent(
      /^Draft$/,
    );
  });

  it("unknown page types remain visible as data but not as a filter chip", async () => {
    const search = parsePageSearch({ pageType: "FUTURE_KIND" });
    renderWithProviders(<PagesList {...search} />, {
      rpc: {
        pages: {
          listPages: () => ({
            pages: [typedPage("future", "Future page", "FUTURE_KIND")],
          }),
          getPage: () => ({
            page: typedPage("future", "Future page", "FUTURE_KIND"),
          }),
          listPageAssetLinks: () => ({ assetLinks: [] }),
        },
      },
    });
    expect(
      await screen.findByRole("link", { name: "Future page" }),
    ).toBeInTheDocument();
    expect(typeCellOf("Future page")).toHaveTextContent(/^FUTURE_KIND$/);
    expect(
      screen.queryByRole("button", { name: "FUTURE_KIND" }),
    ).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: "All" })).toHaveAttribute(
      "aria-pressed",
      "true",
    );
  });

  it("unknown_type_details_badge_is_raw", async () => {
    renderWithProviders(<PageDetails pageId="future" />, {
      rpc: {
        pages: {
          getPage: () => ({
            page: typedPage("future", "Future page", "FUTURE_KIND"),
          }),
          listPageAssetLinks: () => ({ assetLinks: [] }),
        },
      },
    });
    const heading = await screen.findByRole("heading", {
      level: 1,
      name: "Future page",
    });
    expect(heading.nextElementSibling).toHaveTextContent(/^FUTURE_KIND$/);
  });

  it("page_type_filter_preserves_state", async () => {
    renderWithProviders(<PagesList state="PUBLISHED" />, {
      rpc: { pages: { listPages: () => ({ pages: [] }) } },
    });
    await userEvent.click(await screen.findByRole("button", { name: "Class" }));
    expect(navigateMock).toHaveBeenLastCalledWith({
      to: "/pages",
      search: { state: "PUBLISHED", pageType: "CLASS" },
    });
  });

  it("page_type_filter_keeps_type_when_state_changes", async () => {
    renderWithProviders(<PagesList state="PUBLISHED" pageType="CLASS" />, {
      rpc: { pages: { listPages: () => ({ pages: [] }) } },
    });
    await userEvent.click(
      await screen.findByRole("combobox", { name: "State" }),
    );
    await userEvent.click(screen.getByRole("option", { name: "Draft" }));
    expect(navigateMock).toHaveBeenLastCalledWith({
      to: "/pages",
      search: { state: "DRAFT", pageType: "CLASS" },
    });
  });

  it("clear_type_preserves_state", async () => {
    renderWithProviders(<PagesList state="PUBLISHED" pageType="CLASS" />, {
      rpc: { pages: { listPages: () => ({ pages: [] }) } },
    });
    await userEvent.click(await screen.findByRole("button", { name: "All" }));
    expect(navigateMock).toHaveBeenLastCalledWith({
      to: "/pages",
      search: { state: "PUBLISHED" },
    });
  });

  it("reload_with_page_type_queries_the_typed_list", async () => {
    const filters: { domain?: string; state?: PageState; pageType?: string }[] =
      [];
    renderWithProviders(<PagesList state="PUBLISHED" pageType="CLASS" />, {
      rpc: {
        pages: {
          listPages: (request) => {
            filters.push({
              domain: request.domain,
              state: request.state,
              pageType: request.pageType,
            });
            return { pages: [] };
          },
        },
      },
    });
    expect(await screen.findByText("No pages.")).toBeInTheDocument();
    expect(filters).toContainEqual({
      domain: undefined,
      state: PageState.PUBLISHED,
      pageType: "CLASS",
    });
    expect(filters.every((filter) => filter.pageType === "CLASS")).toBe(true);
    expect(screen.getByRole("button", { name: "Class" })).toHaveAttribute(
      "aria-pressed",
      "true",
    );
  });

  it("page_type_search_parses_on_reload", () => {
    expect(
      parsePageSearch({ state: "PUBLISHED", pageType: " CLASS " }),
    ).toEqual({ state: "PUBLISHED", pageType: "CLASS" });
    expect(parsePageSearch({ pageType: "" })).toEqual({ state: "DRAFT" });
    expect(parsePageSearch({})).toEqual({ state: "DRAFT" });
    expect(parsePageSearch({ pageType: "FUTURE_KIND" })).toEqual({
      state: "DRAFT",
    });
  });

  // The class context beside a name comes from one class list, never a
  // GetPage per row. The class-name read has no state filter, so the row
  // queries are the ones that carry a state.
  const classList = (rows: unknown[]) => (request: { state?: PageState }) =>
    request.state === undefined ? { pages: classRows } : { pages: rows };

  const classRows = [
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
  ];
  const propertyRow = (id: string, appliesTo?: string) => ({
    name: `pages/${id}`,
    domain: "domains/finance",
    displayName: "id",
    pageType: "PROPERTY",
    datatype: "STRING",
    ...(appliesTo ? { appliesTo } : {}),
    state: PageState.DRAFT,
  });
  const placesRow = {
    name: "pages/places",
    domain: "domains/finance",
    displayName: "places",
    pageType: "RELATIONSHIP",
    origin: "pages/customer",
    destination: "pages/order",
    state: PageState.DRAFT,
  };

  it("shows the class beside property and relationship names", async () => {
    renderWithProviders(<PagesList />, {
      rpc: {
        pages: {
          listPages: classList([
            propertyRow("id-1", "pages/customer"),
            propertyRow("id-2", "pages/order"),
            placesRow,
          ]),
        },
      },
    });
    expect(
      await screen.findByRole("link", { name: "id · Customer" }),
    ).toHaveAttribute("href", "/pages/id-1");
    expect(screen.getByRole("link", { name: "id · Order" })).toHaveAttribute(
      "href",
      "/pages/id-2",
    );
    expect(
      screen.getByRole("link", { name: "places · Customer → Order" }),
    ).toHaveAttribute("href", "/pages/places");
  });

  it("shows Unavailable class for an absent reference or one outside the readable list", async () => {
    renderWithProviders(<PagesList />, {
      rpc: {
        pages: {
          listPages: classList([
            propertyRow("stale-id", "pages/legacy"),
            placesRow,
          ]),
        },
      },
    });
    expect(
      await screen.findByRole("link", { name: "id · Unavailable class" }),
    ).toBeInTheDocument();
    expect(
      screen.getByRole("link", { name: "places · Customer → Order" }),
    ).toBeInTheDocument();
  });

  it("shows Unavailable class when a saved reference reads back absent", async () => {
    // The fake omits a reference whose target the reader cannot resolve, as
    // the server does; the row then carries no applies_to at all.
    const fake = typedPageRpc({
      pages: [
        {
          id: "customer",
          displayName: "Customer",
          pageType: "CLASS",
          description: "A buyer.",
          state: PageState.DRAFT,
        },
        {
          id: "id-1",
          displayName: "id",
          pageType: "PROPERTY",
          datatype: "STRING",
          appliesTo: "pages/customer",
          state: PageState.DRAFT,
        },
      ],
      forbidden: ["customer"],
    });
    renderWithProviders(<PagesList />, { rpc: { pages: fake.pages } });
    expect(
      await screen.findByRole("link", { name: "id · Unavailable class" }),
    ).toBeInTheDocument();
  });

  it("shows the name alone while the class list is loading", async () => {
    renderWithProviders(<PagesList />, {
      rpc: {
        pages: {
          listPages: (request) =>
            request.state === undefined
              ? new Promise(() => {})
              : { pages: [propertyRow("id-1", "pages/customer")] },
        },
      },
    });
    expect(await screen.findByRole("link", { name: "id" })).toBeInTheDocument();
    await waitFor(() =>
      expect(screen.queryByText(/·/)).not.toBeInTheDocument(),
    );
  });

  it("shows the name alone when the class list fails", async () => {
    let classReads = 0;
    renderWithProviders(<PagesList />, {
      rpc: {
        pages: {
          listPages: (request) => {
            if (request.state === undefined) {
              classReads++;
              throw new ConnectError("Unavailable", Code.Unavailable);
            }
            return { pages: [propertyRow("id-1", "pages/customer")] };
          },
        },
      },
    });
    expect(await screen.findByRole("link", { name: "id" })).toBeInTheDocument();
    // The class read was made and failed; the rows never gain a context.
    await waitFor(() => expect(classReads).toBe(1));
    expect(screen.queryByText("Unavailable class")).not.toBeInTheDocument();
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();
  });

  it("resolves class names without a GetPage per row", async () => {
    const fake = typedPageRpc({
      pages: [
        {
          id: "customer",
          displayName: "Customer",
          pageType: "CLASS",
          description: "A buyer.",
          state: PageState.DRAFT,
        },
        {
          id: "id-1",
          displayName: "id",
          pageType: "PROPERTY",
          datatype: "STRING",
          appliesTo: "pages/customer",
          state: PageState.DRAFT,
        },
      ],
    });
    const pageGets: string[] = [];
    renderWithProviders(<PagesList />, {
      rpc: {
        pages: {
          ...fake.pages,
          getPage: (request) => {
            pageGets.push(request.pageId);
            return fake.pages.getPage!(request);
          },
        },
      },
    });
    expect(
      await screen.findByRole("link", { name: "id · Customer" }),
    ).toBeInTheDocument();
    expect(pageGets).toEqual([]);
  });

  it("leaves Default, Class and unknown-type rows unchanged", async () => {
    const fake = typedPageRpc({
      pages: [
        {
          id: "customer",
          displayName: "Customer",
          pageType: "CLASS",
          description: "A buyer.",
          state: PageState.DRAFT,
        },
        {
          id: "id-1",
          displayName: "id",
          pageType: "PROPERTY",
          datatype: "STRING",
          appliesTo: "pages/customer",
          state: PageState.DRAFT,
        },
        { id: "policy", displayName: "Policy", state: PageState.DRAFT },
        {
          id: "future",
          displayName: "Future page",
          pageType: "FUTURE_KIND",
          state: PageState.DRAFT,
        },
      ],
    });
    renderWithProviders(<PagesList />, { rpc: { pages: fake.pages } });
    await screen.findByRole("link", { name: "id · Customer" });
    expect(screen.getByRole("link", { name: "Customer" })).toBeInTheDocument();
    expect(screen.getByRole("link", { name: "Policy" })).toBeInTheDocument();
    expect(
      screen.getByRole("link", { name: "Future page" }),
    ).toBeInTheDocument();
  });

  it("type_filter_empty_error_retry", async () => {
    let attempts = 0;
    renderWithProviders(<PagesList pageType="CLASS" />, {
      rpc: {
        pages: {
          listPages: (request) => {
            // The class-name read beside the names carries no state filter.
            if (request.state === undefined) return { pages: [] };
            attempts++;
            if (attempts === 1) {
              throw new ConnectError("Unavailable", Code.Unavailable);
            }
            return { pages: [] };
          },
        },
      },
    });
    expect(await screen.findByRole("alert")).toHaveTextContent("Unavailable");
    expect(screen.getByRole("button", { name: "Class" })).toHaveAttribute(
      "aria-pressed",
      "true",
    );
    await userEvent.click(screen.getByRole("button", { name: "Try again" }));
    expect(await screen.findByText("No pages.")).toBeInTheDocument();
    expect(attempts).toBe(2);
  });
});

describe("class page sections", () => {
  const classPage: FakePage = {
    id: "customer-a",
    displayName: "Customer",
    pageType: "CLASS",
    description: "A buyer of goods.",
    body: "Book economy flights.",
    domain: "domains/finance",
  };
  const linkSource = (category: string, assetId: string, assetType: string) =>
    ({ pageId: "customer-a", category, assetType, assetId }) as const;

  it("source_and_related_survive_replacement", async () => {
    const fake = typedPageRpc({
      pages: [classPage],
      links: [
        linkSource(
          "SOURCE",
          "https://example.org/travel",
          "ASSET_TYPE_EXTERNAL_URL",
        ),
        linkSource(
          "RELATED_ASSETS",
          "main.finance.expenses",
          "ASSET_TYPE_UC_TABLE",
        ),
      ],
    });
    renderWithProviders(<PageDetails pageId="customer-a" />, {
      rpc: { pages: fake.pages },
    });

    expect(
      await screen.findByRole("link", { name: "https://example.org/travel" }),
    ).toHaveAttribute("rel", "noopener noreferrer");
    expect(
      screen.getByRole("link", { name: "main.finance.expenses" }),
    ).toHaveAttribute("href", "/catalog/main/finance/table/expenses");
    expect(
      screen.getByRole("heading", { name: "Relationships" }),
    ).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "Source" })).toBeInTheDocument();
    expect(screen.getAllByText("Source", { exact: true })).toHaveLength(1);
    expect(
      screen.getByRole("heading", { name: "Related assets" }),
    ).toBeInTheDocument();
  });

  it("one_section_failure_does_not_hide_body", async () => {
    const fake = typedPageRpc({
      pages: [classPage],
      failList: (call) => call.pageType === "PROPERTY",
    });
    renderWithProviders(<PageDetails pageId="customer-a" />, {
      rpc: { pages: fake.pages },
    });

    expect(
      await screen.findByText("Pages unavailable", { selector: "p" }),
    ).toBeInTheDocument();
    expect(
      screen.getByText("Book economy flights.", { selector: "pre" }),
    ).toBeInTheDocument();
    expect(
      screen.getByRole("heading", { name: "Synonyms" }),
    ).toBeInTheDocument();
    expect(
      screen.getByRole("heading", { name: "Properties" }),
    ).toBeInTheDocument();
    expect(
      screen.getByRole("button", { name: "Try again" }),
    ).toBeInTheDocument();
    expect(await screen.findByText("No relationships.")).toBeInTheDocument();
  });
});

describe("typed detail integration", () => {
  it("property_page_lists_its_type_fields_beside_the_class", async () => {
    const fake = typedPageRpc({
      pages: [
        {
          id: "customer-a",
          displayName: "Customer",
          pageType: "CLASS",
          domain: "domains/finance",
        },
        {
          id: "email",
          displayName: "Email",
          pageType: "PROPERTY",
          domain: "domains/finance",
          appliesTo: "pages/customer-a",
          datatype: "URI",
        },
      ],
    });
    renderWithProviders(<PageDetails pageId="email" />, {
      rpc: { pages: fake.pages },
    });

    expect(
      await screen.findByText("URI", { selector: "dd" }),
    ).toBeInTheDocument();
    expect(
      await screen.findByRole("button", { name: "Customer" }),
    ).toBeInTheDocument();
    expect(
      screen.getByRole("heading", { name: "Details" }),
    ).toBeInTheDocument();
  });
});

describe("typed page authoring", () => {
  const customerPage: FakePage = {
    id: "customer-a",
    displayName: "Customer",
    pageType: "CLASS",
    description: "A buyer of goods.",
    domain: "domains/finance",
  };
  const supplierPage: FakePage = {
    id: "supplier",
    displayName: "Supplier",
    pageType: "CLASS",
    description: "A seller.",
    domain: "domains/finance",
  };
  const emailPage: FakePage = {
    id: "email",
    displayName: "Email",
    pageType: "PROPERTY",
    domain: "domains/finance",
    appliesTo: "pages/customer-a",
    datatype: "STRING",
    dataMapping: {
      assetType: "ASSET_TYPE_UC_TABLE",
      assetId: "main.finance.customers",
    },
    column: "email",
  };
  const tableLink = {
    pageId: "customer-a",
    category: "DATA_MAPPING",
    assetType: "ASSET_TYPE_UC_TABLE",
    assetId: "main.finance.customers",
  } as const;
  // Request IDs are generated per attempt, so tests compare the rest.
  const withoutRequestId = (json: Record<string, unknown>) => {
    const { requestId: _requestId, ...rest } = json;
    return rest;
  };
  const pick = async (name: string, option: string) => {
    await userEvent.click(screen.getByRole("combobox", { name }));
    await userEvent.click(await screen.findByRole("option", { name: option }));
  };
  const typedRpc = (
    pages: FakePage[],
    links: {
      pageId: string;
      category: string;
      assetType: string;
      assetId: string;
    }[] = [],
  ) => typedPageRpc({ pages, links });

  it("creates a property from the new page form with exactly its typed fields", async () => {
    const created: Record<string, unknown>[] = [];
    const fake = typedRpc([customerPage, supplierPage]);
    renderWithProviders(<PageNew initialValues={newPageValues} />, {
      rpc: {
        ...baseRpc,
        pages: {
          ...fake.pages,
          createPage: (request) => {
            created.push(
              withoutRequestId(toJson(CreatePageRequestSchema, request)),
            );
            return { page: { name: "pages/new-email" } };
          },
        },
      },
    });
    await userEvent.click(
      await screen.findByRole("checkbox", { name: "Advanced modeling" }),
    );
    await pick("Type", "Property");
    await pick("Datatype", "String");
    await pick("Applies to", "Customer · finance");
    await userEvent.click(screen.getByRole("button", { name: "Save" }));

    await waitFor(() => expect(navigateMock).toHaveBeenCalledTimes(1));
    expect(created).toEqual([
      {
        domain: "domains/finance",
        displayName: "Travel policy",
        synonyms: ["Business travel"],
        pageType: "PROPERTY",
        datatype: "STRING",
        appliesTo: "pages/customer-a",
      },
    ]);
  });

  it("creates a class only after its description is written", async () => {
    const created: Record<string, unknown>[] = [];
    renderWithProviders(<PageNew initialValues={newPageValues} />, {
      rpc: {
        ...baseRpc,
        pages: {
          createPage: (request) => {
            created.push(
              withoutRequestId(toJson(CreatePageRequestSchema, request)),
            );
            return { page: { name: "pages/new-class" } };
          },
        },
      },
    });
    await userEvent.click(
      await screen.findByRole("checkbox", { name: "Advanced modeling" }),
    );
    await pick("Type", "Class");
    const save = screen.getByRole("button", { name: "Save" });
    expect(save).toBeDisabled();
    await userEvent.type(
      screen.getByLabelText("Description"),
      "A buyer of goods.",
    );
    await userEvent.click(save);

    await waitFor(() => expect(navigateMock).toHaveBeenCalledTimes(1));
    expect(created).toEqual([
      {
        domain: "domains/finance",
        displayName: "Travel policy",
        synonyms: ["Business travel"],
        pageType: "CLASS",
        description: "A buyer of goods.",
      },
    ]);
  });

  it("creates a relationship with its cardinality and axioms, and no property fields", async () => {
    const created: Record<string, unknown>[] = [];
    const fake = typedRpc([customerPage, supplierPage]);
    renderWithProviders(<PageNew initialValues={newPageValues} />, {
      rpc: {
        ...baseRpc,
        pages: {
          ...fake.pages,
          createPage: (request) => {
            created.push(
              withoutRequestId(toJson(CreatePageRequestSchema, request)),
            );
            return { page: { name: "pages/new-rel" } };
          },
        },
      },
    });
    await userEvent.click(
      await screen.findByRole("checkbox", { name: "Advanced modeling" }),
    );
    await pick("Type", "Relationship");
    await pick("Origin", "Customer · finance");
    await pick("Destination", "Supplier · finance");
    await userEvent.click(screen.getByText("Advanced"));
    await pick("Cardinality", "One to many");
    await userEvent.type(screen.getByLabelText("Axioms"), "uc:a uc:b .");
    await userEvent.click(screen.getByRole("button", { name: "Save" }));

    await waitFor(() => expect(navigateMock).toHaveBeenCalledTimes(1));
    expect(created).toEqual([
      {
        domain: "domains/finance",
        displayName: "Travel policy",
        synonyms: ["Business travel"],
        pageType: "RELATIONSHIP",
        origin: "pages/customer-a",
        destination: "pages/supplier",
        cardinality: "ONE_TO_MANY",
        axioms: "uc:a uc:b .",
      },
    ]);
  });

  it("rotates the request ID when modeling changes and reuses it for an unchanged retry", async () => {
    const ids: string[] = [];
    const fake = typedRpc([customerPage]);
    renderWithProviders(<PageNew initialValues={newPageValues} />, {
      rpc: {
        ...baseRpc,
        pages: {
          ...fake.pages,
          createPage: (request) => {
            ids.push(request.requestId!);
            throw new ConnectError("Response lost", Code.Unavailable);
          },
        },
      },
    });
    await userEvent.click(
      await screen.findByRole("checkbox", { name: "Advanced modeling" }),
    );
    await pick("Type", "Property");
    await pick("Datatype", "String");
    await pick("Applies to", "Customer · finance");
    await userEvent.click(screen.getByRole("button", { name: "Save" }));
    expect(await screen.findByRole("alert")).toHaveTextContent("Response lost");

    await pick("Datatype", "Int");
    await userEvent.click(screen.getByRole("button", { name: "Save" }));
    await waitFor(() => expect(ids).toHaveLength(2));
    expect(ids[0]).not.toBe(ids[1]);
    await waitFor(() =>
      expect(screen.getByRole("button", { name: "Save" })).toBeEnabled(),
    );
    await userEvent.click(screen.getByRole("button", { name: "Save" }));
    await waitFor(() => expect(ids).toHaveLength(3));
    expect(ids[2]).toBe(ids[1]);
  });

  it("sends only the changed fields when editing, and never the type, domain or owner", async () => {
    const requests: Record<string, unknown>[] = [];
    const fake = typedRpc([customerPage, supplierPage, emailPage], [tableLink]);
    renderWithProviders(<PageDetails pageId="email" />, {
      rpc: {
        pages: {
          ...fake.pages,
          updatePage: (request) => {
            requests.push(toJson(UpdatePageRequestSchema, request));
            return { page: { name: "pages/email" } };
          },
        },
      },
    });
    await userEvent.click(await screen.findByRole("button", { name: "Edit" }));
    expect(screen.getByRole("combobox", { name: "Type" })).toBeDisabled();
    await pick("Datatype", "Int");
    await userEvent.click(screen.getByRole("button", { name: "Save" }));

    await waitFor(() => expect(requests).toHaveLength(1));
    expect(requests[0]).toEqual({
      pageId: "email",
      datatype: "INT",
    });
  });

  it("diffs a save against the page as it was when editing began", async () => {
    const requests: Record<string, unknown>[] = [];
    // The mapping is unreadable at first, so the server omits it. It becomes
    // readable while the editor is open.
    let mapped = false;
    const fake = typedRpc(
      [
        customerPage,
        supplierPage,
        { ...emailPage, dataMapping: undefined, column: undefined },
      ],
      [],
    );
    const getPage = fake.pages.getPage!;
    const client = makeQueryClient();
    renderWithProviders(<PageDetails pageId="email" />, {
      client,
      rpc: {
        pages: {
          ...fake.pages,
          getPage: (request, context) => {
            const reply = getPage!(request, context);
            if (mapped && request.pageId === "email") {
              reply.page!.dataMapping = {
                assetType: "ASSET_TYPE_UC_TABLE",
                assetId: "main.finance.customers",
              };
            }
            return reply;
          },
          updatePage: (request) => {
            requests.push(toJson(UpdatePageRequestSchema, request));
            return { page: { name: "pages/email" } };
          },
        },
      },
    });
    await userEvent.click(await screen.findByRole("button", { name: "Edit" }));
    await userEvent.type(
      screen.getByRole("textbox", { name: "Description" }),
      "Work email",
    );

    mapped = true;
    await client.invalidateQueries();
    await waitFor(() =>
      expect(
        screen.getByRole("combobox", { name: "Data mapping" }),
      ).toBeInTheDocument(),
    );
    await userEvent.click(screen.getByRole("button", { name: "Save" }));

    await waitFor(() => expect(requests).toHaveLength(1));
    expect(requests[0]).toEqual({
      pageId: "email",
      description: "Work email",
    });
  });

  it("clears the mapping and column when the property moves to another class", async () => {
    const requests: Record<string, unknown>[] = [];
    const fake = typedRpc([customerPage, supplierPage, emailPage], [tableLink]);
    renderWithProviders(<PageDetails pageId="email" />, {
      rpc: {
        pages: {
          ...fake.pages,
          updatePage: (request) => {
            requests.push(toJson(UpdatePageRequestSchema, request));
            return { page: { name: "pages/email" } };
          },
        },
      },
    });
    await userEvent.click(await screen.findByRole("button", { name: "Edit" }));
    await pick("Applies to", "Supplier · finance");
    await userEvent.click(screen.getByRole("button", { name: "Save" }));

    await waitFor(() => expect(requests).toHaveLength(1));
    expect(requests[0]).toEqual({
      pageId: "email",
      appliesTo: "pages/supplier",
      clearFields: ["data_mapping", "column"],
    });
  });

  it("does not clear a mapping whose link the editor cannot read", async () => {
    const requests: Record<string, unknown>[] = [];
    const fake = typedRpc([customerPage, emailPage], [tableLink]);
    renderWithProviders(<PageDetails pageId="email" />, {
      rpc: {
        pages: {
          ...fake.pages,
          listPageAssetLinks: (request, context) => {
            if (request.category === "DATA_MAPPING") {
              throw new ConnectError("denied", Code.PermissionDenied);
            }
            return fake.pages.listPageAssetLinks!(request, context);
          },
          updatePage: (request) => {
            requests.push(toJson(UpdatePageRequestSchema, request));
            return { page: { name: "pages/email" } };
          },
        },
      },
    });
    await userEvent.click(await screen.findByRole("button", { name: "Edit" }));
    await userEvent.clear(screen.getByLabelText("Name"));
    await userEvent.type(screen.getByLabelText("Name"), "Email address");
    await userEvent.click(screen.getByRole("button", { name: "Save" }));

    await waitFor(() => expect(requests).toHaveLength(1));
    expect(requests[0]).toEqual({
      pageId: "email",
      displayName: "Email address",
    });
  });

  it("clears a relationship's cardinality when it is set to no cardinality", async () => {
    const requests: Record<string, unknown>[] = [];
    const relationship: FakePage = {
      id: "places-order",
      displayName: "Places order",
      pageType: "RELATIONSHIP",
      domain: "domains/finance",
      origin: "pages/customer-a",
      destination: "pages/supplier",
      cardinality: "MANY_TO_ONE",
    };
    const fake = typedRpc([customerPage, supplierPage, relationship]);
    renderWithProviders(<PageDetails pageId="places-order" />, {
      rpc: {
        pages: {
          ...fake.pages,
          updatePage: (request) => {
            requests.push(toJson(UpdatePageRequestSchema, request));
            return { page: { name: "pages/places-order" } };
          },
        },
      },
    });
    await userEvent.click(await screen.findByRole("button", { name: "Edit" }));
    await userEvent.click(screen.getByText("Advanced"));
    await pick("Cardinality", "No cardinality");
    await userEvent.click(screen.getByRole("button", { name: "Save" }));

    await waitFor(() => expect(requests).toHaveLength(1));
    expect(requests[0]).toEqual({
      pageId: "places-order",
      clearFields: ["cardinality"],
    });
  });
});

describe("typed detail mappings", () => {
  it("shows a dash for a table mapping without a column", async () => {
    const fake = typedPageRpc({
      pages: [
        {
          id: "email",
          displayName: "Email",
          pageType: "PROPERTY",
          domain: "domains/finance",
          datatype: "STRING",
          appliesTo: "pages/customer-a",
          dataMapping: {
            assetType: "ASSET_TYPE_UC_TABLE",
            assetId: "main.finance.customers",
          },
        },
        {
          id: "customer-a",
          displayName: "Customer",
          pageType: "CLASS",
          domain: "domains/finance",
        },
      ],
    });
    renderWithProviders(<PageDetails pageId="email" />, {
      rpc: { pages: fake.pages },
    });
    const label = await screen.findByText("Column mapping", { selector: "dt" });
    const cell = label.nextElementSibling as HTMLElement;
    expect(cell).toHaveTextContent(/^—$/);
    expect(cell.querySelector('[data-slot="tooltip-trigger"]')).toBeNull();
  });
});

describe("reference focus across a save-triggered refetch", () => {
  // A save invalidates every page read. Holding the refetch open shows the
  // reference's loading text, while the same focused element stays mounted.
  const gatedPages = (fake: ReturnType<typeof typedPageRpc>) => {
    const getPage = fake.pages.getPage!;
    const gate = { holding: false, release: () => {} };
    const wait = new Promise<void>((resolve) => {
      gate.release = resolve;
    });
    return {
      gate,
      pages: {
        ...fake.pages,
        getPage: async (request: { pageId: string }, context: never) => {
          if (gate.holding) await wait;
          return getPage(request, context);
        },
      },
    };
  };

  it("keeps a focused class reference focused, with the same element, across the refetch", async () => {
    const fake = typedPageRpc({
      pages: [
        {
          id: "11111111-1111-4111-8111-111111111111",
          displayName: "Customer",
          pageType: "CLASS",
          domain: "domains/finance",
        },
        {
          id: "email",
          displayName: "Email",
          pageType: "PROPERTY",
          domain: "domains/finance",
          datatype: "STRING",
          appliesTo: "pages/11111111-1111-4111-8111-111111111111",
        },
      ],
    });
    const { gate, pages } = gatedPages(fake);
    const client = makeQueryClient();
    renderWithProviders(<PageDetails pageId="email" />, {
      rpc: { pages },
      client,
    });
    const reference = await screen.findByRole("button", { name: "Customer" });
    reference.focus();

    gate.holding = true;
    void client.invalidateQueries();
    await waitFor(() => expect(reference).toHaveTextContent("Loading…"));
    expect(reference).toHaveFocus();
    gate.release();
    await waitFor(() => expect(reference).toHaveTextContent("Customer"));
    expect(reference).toHaveFocus();
    expect(screen.getByRole("button", { name: "Customer" })).toBe(reference);
  });

  it("keeps a focused relationship row label focused across the refetch", async () => {
    const fake = typedPageRpc({
      pages: [
        {
          id: "11111111-1111-4111-8111-111111111111",
          displayName: "Customer",
          pageType: "CLASS",
          domain: "domains/finance",
        },
        {
          id: "33333333-3333-4333-8333-333333333333",
          displayName: "Order",
          pageType: "CLASS",
          domain: "domains/finance",
        },
        {
          id: "places-order",
          displayName: "Places order",
          pageType: "RELATIONSHIP",
          domain: "domains/finance",
          origin: "pages/11111111-1111-4111-8111-111111111111",
          destination: "pages/33333333-3333-4333-8333-333333333333",
          cardinality: "MANY_TO_ONE",
        },
      ],
    });
    const { gate, pages } = gatedPages(fake);
    const client = makeQueryClient();
    renderWithProviders(
      <PageDetails pageId="11111111-1111-4111-8111-111111111111" />,
      {
        rpc: { pages },
        client,
      },
    );
    const label = await screen.findByRole("button", { name: "Order" });
    label.focus();

    gate.holding = true;
    void client.invalidateQueries();
    await waitFor(() => expect(label).toHaveTextContent("Loading…"));
    expect(label).toHaveFocus();
    gate.release();
    await waitFor(() => expect(label).toHaveTextContent("Order"));
    expect(label).toHaveFocus();
  });
});

describe("page route search", () => {
  it("reads only a true edit flag from the page search", () => {
    expect(parsePageDetailsSearch({ edit: true })).toEqual({ edit: true });
    expect(parsePageDetailsSearch({ edit: "true" })).toEqual({ edit: true });
    expect(parsePageDetailsSearch({ edit: "yes" })).toEqual({});
    expect(parsePageDetailsSearch({})).toEqual({});
  });
});

it("opens a blank page without reading a snippet", async () => {
  const getSnippet = vi.fn(() => ({}));
  renderWithProviders(<PageNew {...({ fromSnippet: "travel" } as object)} />, {
    rpc: { ...baseRpc, snippets: { getSnippet } },
  });
  expect(await screen.findByLabelText("Name")).toHaveValue("");
  expect(getSnippet).not.toHaveBeenCalled();
});
