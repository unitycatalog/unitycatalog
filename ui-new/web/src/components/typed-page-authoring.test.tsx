import { describe, expect, it, vi } from "vitest";
import { screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { Code, ConnectError } from "@connectrpc/connect";
import { toJson } from "@bufbuild/protobuf";
import {
  CreatePageRequestSchema,
  PageState,
  UpdatePageRequestSchema,
} from "@/gen/uc/v1/page_pb";
import { makeQueryClient, renderWithProviders } from "@/test/providers";
import type { RpcHandlers } from "@/test/providers";
import { typedPageRpc, type FakePage } from "@/test/typedPageFakes";
import { navigateMock } from "@/test/tanstack-router-mock";

vi.mock("@tanstack/react-router", () => import("@/test/tanstack-router-mock"));

import PageDetails from "@/pages/PageDetails";
import TypedPageCreatePanel from "@/components/TypedPageCreatePanel";
import { create } from "@bufbuild/protobuf";
import { PageSchema } from "@/gen/uc/v1/page_pb";

const customer: FakePage = {
  id: "11111111-1111-4111-8111-111111111111",
  displayName: "Customer",
  pageType: "CLASS",
  description: "A buyer of goods.",
  domain: "domains/finance",
};
const order: FakePage = {
  id: "33333333-3333-4333-8333-333333333333",
  displayName: "Order",
  pageType: "CLASS",
  description: "A purchase.",
  domain: "domains/finance",
};
const supplier: FakePage = {
  id: "44444444-4444-4444-8444-444444444444",
  displayName: "Supplier",
  pageType: "CLASS",
  description: "A seller.",
  domain: "domains/finance",
};
const email: FakePage = {
  id: "email",
  displayName: "Email",
  pageType: "PROPERTY",
  domain: "domains/finance",
  appliesTo: "pages/11111111-1111-4111-8111-111111111111",
  datatype: "STRING",
  dataMapping: {
    assetType: "ASSET_TYPE_UC_TABLE",
    assetId: "main.finance.customers",
  },
  column: "email",
};
const tableLink = {
  pageId: "11111111-1111-4111-8111-111111111111",
  category: "DATA_MAPPING",
  assetType: "ASSET_TYPE_UC_TABLE",
  assetId: "main.finance.customers",
};
const notes: FakePage = {
  id: "notes",
  displayName: "Notes",
  domain: "domains/finance",
};
const placesOrder: FakePage = {
  id: "77777777-7777-4777-8777-777777777777",
  displayName: "Places order",
  pageType: "RELATIONSHIP",
  domain: "domains/finance",
  origin: "pages/11111111-1111-4111-8111-111111111111",
  destination: "pages/33333333-3333-4333-8333-333333333333",
  cardinality: "MANY_TO_ONE",
};

// A catalog with one schema that holds a table, a view and a function.
const catalogRpc: RpcHandlers = {
  catalogs: {
    listCatalogs: () => ({ catalogs: [{ name: "main" }] }),
  },
  schemas: {
    listSchemas: () => ({
      schemas: [{ name: "finance", catalogName: "main" }],
    }),
  },
  tables: {
    listTables: () => ({
      tables: [
        { name: "customers", catalogName: "main", schemaName: "finance" },
      ],
    }),
  },
  views: {
    listViews: () => ({
      views: [
        {
          name: "customer_metrics",
          catalogName: "main",
          schemaName: "finance",
        },
      ],
    }),
  },
  functions: {
    listFunctions: () => ({
      functions: [
        { name: "normalize_email", catalogName: "main", schemaName: "finance" },
      ],
    }),
  },
};

// Two domains, so a class in the other one can move the page's domain.
const domainRpc: RpcHandlers = {
  domains: {
    listDomains: () => ({
      domains: [
        { name: "domains/finance", domainId: "finance" },
        { name: "domains/sales", domainId: "sales" },
      ],
    }),
  },
};

// A class in the sales domain, for a cross-domain class change.
const salesSupplier: FakePage = { ...supplier, domain: "domains/sales" };

// The request without its per-attempt ID, as the server receives it.
const withoutRequestId = (request: unknown) => {
  const { requestId: _requestId, ...rest } = toJson(
    CreatePageRequestSchema,
    request as Parameters<typeof toJson>[1] & object,
  ) as Record<string, unknown>;
  return rest;
};

type PagesRpc = NonNullable<RpcHandlers["pages"]>;

function renderPage(
  pageId: string,
  pages: Partial<PagesRpc>,
  props: { initialEditing?: boolean } = {},
) {
  return renderWithProviders(<PageDetails pageId={pageId} {...props} />, {
    rpc: { ...catalogRpc, ...domainRpc, pages: pages as PagesRpc },
    client: makeQueryClient(),
  });
}

async function pick(scope: HTMLElement, name: string, option: string) {
  await userEvent.click(within(scope).getByRole("combobox", { name }));
  await userEvent.click(await screen.findByRole("option", { name: option }));
}

const dialogOf = (name: string) => screen.findByRole("dialog", { name });

describe("scoped name collisions", () => {
  it.each([
    [email, "Customer already has a property named Email."],
    [
      placesOrder,
      "Customer → Order already has a relationship named Places order.",
    ],
  ])(
    "shows the class scope when publishing $pageType",
    async (subject, message) => {
      const fake = typedPageRpc({
        pages: [customer, order, { ...subject, state: PageState.DRAFT }],
      });
      renderPage(subject.id, {
        ...fake.pages,
        updatePage: () => {
          throw new ConnectError(
            "A published page already has the name: duplicate",
            Code.AlreadyExists,
          );
        },
      });
      await userEvent.click(
        await screen.findByRole("button", { name: "Publish" }),
      );
      const alert = await screen.findByRole("alert");
      expect(alert).toHaveTextContent(message);
      expect(alert).toHaveFocus();
    },
  );

  it("uses edited values and class scope when saving a published property", async () => {
    const fake = typedPageRpc({ pages: [customer, email] });
    renderPage(email.id, {
      ...fake.pages,
      updatePage: () => {
        throw new ConnectError(
          "A published page already has the name: Phone",
          Code.AlreadyExists,
        );
      },
    });
    await userEvent.click(await screen.findByRole("button", { name: "Edit" }));
    const name = screen.getByRole("textbox", { name: "Name" });
    await userEvent.clear(name);
    await userEvent.type(name, "Phone");
    await userEvent.click(screen.getByRole("button", { name: "Save" }));
    const alert = await screen.findByRole("alert");
    expect(alert).toHaveTextContent(
      "Customer already has a property named Phone.",
    );
    expect(alert).toHaveFocus();
    expect(name).toHaveValue("Phone");
  });

  it("retains the server message when a class is unreadable", async () => {
    const fake = typedPageRpc({
      pages: [customer, email],
      forbidden: [customer.id],
    });
    renderPage(email.id, {
      ...fake.pages,
      updatePage: () => {
        throw new ConnectError(
          "A published page already has the name: Email",
          Code.AlreadyExists,
        );
      },
    });
    await userEvent.click(
      await screen.findByRole("button", { name: "Unpublish" }),
    );
    const alert = await screen.findByRole("alert");
    expect(alert).toHaveTextContent(
      "A published page already has the name: Email",
    );
    expect(alert).not.toHaveTextContent("Unavailable class");
    expect(alert).not.toHaveTextContent("Customer");
  });

  it("preserves non-collision errors", async () => {
    const fake = typedPageRpc({ pages: [customer, email] });
    renderPage(email.id, {
      ...fake.pages,
      updatePage: () => {
        throw new ConnectError("Service unavailable", Code.Unavailable);
      },
    });
    await userEvent.click(
      await screen.findByRole("button", { name: "Unpublish" }),
    );
    expect(await screen.findByRole("alert")).toHaveTextContent(
      "Service unavailable",
    );
  });
});

describe("add property panel", () => {
  it("prefills the class and fixes the type to Property", async () => {
    const fake = typedPageRpc({ pages: [customer, email] });
    renderPage("11111111-1111-4111-8111-111111111111", fake.pages);
    await userEvent.click(
      await screen.findByRole("button", { name: "Add property" }),
    );
    const dialog = await dialogOf("Add property");
    expect(dialog).toHaveAccessibleDescription(
      "Creates a new property on the selected class. It uses that class's domain unless you choose another.",
    );
    expect(
      within(dialog).getByRole("combobox", { name: "Type" }),
    ).toBeDisabled();
    expect(
      within(dialog).getByRole("combobox", { name: "Type" }),
    ).toHaveTextContent("Property");
    await waitFor(() =>
      expect(
        within(dialog).getByRole("combobox", { name: "Applies to" }),
      ).toHaveTextContent("Customer"),
    );
    expect(within(dialog).getByRole("button", { name: "Save" })).toBeDisabled();
  });

  it("saves the property, keeps the class open and lists the new row", async () => {
    const fake = typedPageRpc({ pages: [customer] });
    renderPage("11111111-1111-4111-8111-111111111111", fake.pages);
    await userEvent.click(
      await screen.findByRole("button", { name: "Add property" }),
    );
    const dialog = await dialogOf("Add property");
    await userEvent.type(
      within(dialog).getByRole("textbox", { name: "Name" }),
      "Email address",
    );
    await waitFor(() =>
      expect(
        within(dialog).getByRole("combobox", { name: "Applies to" }),
      ).toHaveTextContent("Customer"),
    );
    await pick(dialog, "Datatype", "String");
    await userEvent.click(within(dialog).getByRole("button", { name: "Save" }));

    await waitFor(() =>
      expect(screen.queryByRole("dialog")).not.toBeInTheDocument(),
    );
    expect(fake.creates).toHaveLength(1);
    expect(fake.creates[0]).toMatchObject({
      pageType: "PROPERTY",
      domain: "domains/finance",
      appliesTo: "pages/11111111-1111-4111-8111-111111111111",
      datatype: "STRING",
      displayName: "Email address",
    });
    expect(
      await screen.findByRole("button", { name: "Email address" }),
    ).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "Properties" })).toBeVisible();
  });

  it("keeps the values and a focused alert when the save fails", async () => {
    const fake = typedPageRpc({ pages: [customer] });
    renderPage("11111111-1111-4111-8111-111111111111", {
      ...fake.pages,
      createPage: () => {
        throw new ConnectError("Name is taken", Code.AlreadyExists);
      },
    });
    await userEvent.click(
      await screen.findByRole("button", { name: "Add property" }),
    );
    const dialog = await dialogOf("Add property");
    const name = within(dialog).getByRole("textbox", { name: "Name" });
    await userEvent.type(name, "Email address");
    await pick(dialog, "Datatype", "String");
    await userEvent.click(within(dialog).getByRole("button", { name: "Save" }));

    const alert = await within(dialog).findByRole("alert");
    expect(alert).toHaveTextContent("Name is taken");
    expect(alert).toHaveFocus();
    expect(name).toHaveValue("Email address");
  });

  it("returns focus to the Add property button on Escape", async () => {
    const fake = typedPageRpc({ pages: [customer] });
    renderPage("11111111-1111-4111-8111-111111111111", fake.pages);
    const add = await screen.findByRole("button", { name: "Add property" });
    add.focus();
    await userEvent.keyboard("{Enter}");
    await dialogOf("Add property");
    await userEvent.keyboard("{Escape}");
    await waitFor(() =>
      expect(screen.queryByRole("dialog")).not.toBeInTheDocument(),
    );
    await waitFor(() => expect(add).toHaveFocus());
  });

  it("reuses the request ID when a lost response is retried", async () => {
    const fake = typedPageRpc({ pages: [customer] });
    const inner = fake.pages.createPage!;
    let lost = true;
    renderPage("11111111-1111-4111-8111-111111111111", {
      ...fake.pages,
      createPage: (request, context) => {
        const reply = inner(request, context);
        if (lost) {
          lost = false;
          throw new ConnectError("Response lost", Code.Unavailable);
        }
        return reply;
      },
    });
    await userEvent.click(
      await screen.findByRole("button", { name: "Add property" }),
    );
    const dialog = await dialogOf("Add property");
    await userEvent.type(
      within(dialog).getByRole("textbox", { name: "Name" }),
      "Email address",
    );
    await pick(dialog, "Datatype", "String");
    await userEvent.click(within(dialog).getByRole("button", { name: "Save" }));
    expect(await within(dialog).findByRole("alert")).toHaveTextContent(
      "Response lost",
    );

    await userEvent.click(within(dialog).getByRole("button", { name: "Save" }));
    await waitFor(() =>
      expect(screen.queryByRole("dialog")).not.toBeInTheDocument(),
    );
    expect(fake.creates).toHaveLength(2);
    expect(fake.creates[1].requestId).toBe(fake.creates[0].requestId);
  });

  it("sends one create for a double click on Save", async () => {
    const fake = typedPageRpc({ pages: [customer] });
    renderPage("11111111-1111-4111-8111-111111111111", fake.pages);
    await userEvent.click(
      await screen.findByRole("button", { name: "Add property" }),
    );
    const dialog = await dialogOf("Add property");
    await userEvent.type(
      within(dialog).getByRole("textbox", { name: "Name" }),
      "Email address",
    );
    await pick(dialog, "Datatype", "String");
    await userEvent.dblClick(
      within(dialog).getByRole("button", { name: "Save" }),
    );
    await waitFor(() =>
      expect(screen.queryByRole("dialog")).not.toBeInTheDocument(),
    );
    expect(fake.creates).toHaveLength(1);
  });
});

describe("relationship draft row", () => {
  it("shows one retryable error card for failed relationship reads", async () => {
    let failing = true;
    const fake = typedPageRpc({
      pages: [customer, order, placesOrder],
      failList: (call) =>
        failing &&
        (call.pageType === "CLASS" || call.pageType === "RELATIONSHIP"),
    });
    renderPage(customer.id, fake.pages);
    const section = (
      await screen.findByRole("heading", { name: "Relationships" })
    ).closest("section") as HTMLElement;
    await waitFor(() =>
      expect(within(section).getAllByRole("alert")).toHaveLength(1),
    );
    const alert = within(section).getByRole("alert");
    expect(alert).toHaveClass("rounded-md", "bg-destructive/10");
    expect(alert).toHaveTextContent("Pages unavailable");
    failing = false;
    await userEvent.click(
      within(alert).getByRole("button", { name: "Try again" }),
    );
    expect(
      await within(section).findByRole("button", { name: "Places order" }),
    ).toBeInTheDocument();
    await waitFor(() =>
      expect(within(section).queryByRole("alert")).not.toBeInTheDocument(),
    );
  });

  it("adds the draft after existing relationships inside the table with equal-width selectors", async () => {
    const fake = typedPageRpc({ pages: [customer, order, placesOrder] });
    renderPage(customer.id, fake.pages);
    const existing = (
      await screen.findByRole("button", { name: "Places order" })
    ).closest("tr") as HTMLElement;
    await userEvent.click(
      screen.getByRole("button", { name: "Add relationship" }),
    );
    const draft = screen.getByRole("group", { name: "New relationship" });
    const row = draft.closest("tr") as HTMLElement;
    expect(row).toBeInTheDocument();
    expect(row.closest("table")).toBe(existing.closest("table"));
    expect(
      existing.compareDocumentPosition(row) & Node.DOCUMENT_POSITION_FOLLOWING,
    ).toBeTruthy();
    await pick(draft, "Relationship", "Child of");
    const relationship = within(draft).getByRole("combobox", {
      name: "Relationship",
    });
    const asset = within(draft).getByRole("combobox", {
      name: "Relevant asset",
    });
    expect(relationship).toHaveClass("w-full");
    expect(asset).toHaveClass("w-full");
    expect(relationship.parentElement?.parentElement).toBe(
      asset.parentElement?.parentElement,
    );
    expect(relationship.parentElement?.parentElement).toHaveClass(
      "grid",
      "grid-cols-2",
    );
    expect(within(row).getByRole("button", { name: "Save" })).toBeDisabled();
    expect(within(row).getByRole("button", { name: "Cancel" })).toBeEnabled();
  });

  it("shows a table for a draft even when there are no relationships", async () => {
    const fake = typedPageRpc({ pages: [notes] });
    renderPage("notes", fake.pages);
    await userEvent.click(
      await screen.findByRole("button", { name: "Add relationship" }),
    );
    const draft = screen.getByRole("group", { name: "New relationship" });
    expect(draft.closest("tr")?.closest("table")).toBeInTheDocument();
  });

  it("offers the three class relations and Create new relationship", async () => {
    const fake = typedPageRpc({ pages: [customer, order] });
    renderPage("11111111-1111-4111-8111-111111111111", fake.pages);
    await userEvent.click(
      await screen.findByRole("button", { name: "Add relationship" }),
    );
    await userEvent.click(
      screen.getByRole("combobox", { name: "Relationship" }),
    );
    const options = await screen.findAllByRole("option");
    expect(options.map((option) => option.textContent)).toEqual([
      "Child of",
      "Equivalent to",
      "Replaces",
      "Related to",
      "Sources",
      "Create new relationship",
    ]);
  });

  it("lets a class relate to a page of another type", async () => {
    const fake = typedPageRpc({ pages: [customer, notes] });
    renderPage("11111111-1111-4111-8111-111111111111", fake.pages);
    await userEvent.click(
      await screen.findByRole("button", { name: "Add relationship" }),
    );
    await pick(document.body, "Relationship", "Related to");
    await pick(document.body, "Relevant asset", "Page");
    await pick(document.body, "Relevant page", "Notes");
    await userEvent.click(screen.getByRole("button", { name: "Save" }));
    await waitFor(() => expect(fake.linkCreates).toHaveLength(1));
    expect(fake.linkCreates[0]).toMatchObject({
      category: "RELATED_ASSETS",
      assetType: "ASSET_TYPE_ACCOUNT_PAGE",
      assetId: "notes",
    });
    const section = screen
      .getByRole("heading", { name: "Relationships" })
      .closest("section") as HTMLElement;
    expect(
      within(section).getAllByRole("heading", { name: "Source" }),
    ).toHaveLength(1);
    expect(
      within(section).getAllByRole("heading", { name: "Related assets" }),
    ).toHaveLength(1);
  });

  it("distinguishes same-named classes in relationship targets", async () => {
    const otherOrder = {
      ...order,
      id: "55555555-5555-4555-8555-555555555555",
      domain: "domains/sales",
    };
    const fake = typedPageRpc({ pages: [customer, order, otherOrder] });
    renderPage(customer.id, fake.pages);
    await userEvent.click(
      await screen.findByRole("button", { name: "Add relationship" }),
    );
    await pick(document.body, "Relationship", "Child of");
    await userEvent.click(
      screen.getByRole("combobox", { name: "Relevant asset" }),
    );
    expect(
      await screen.findByRole("option", { name: "Order · finance" }),
    ).toBeInTheDocument();
    await userEvent.click(
      screen.getByRole("option", { name: "Order · sales" }),
    );
    await userEvent.click(screen.getByRole("button", { name: "Save" }));
    await waitFor(() => expect(fake.linkCreates).toHaveLength(1));
    expect(fake.linkCreates[0].assetId).toBe(otherOrder.id);
  });

  it("lists only other readable classes as relevant assets", async () => {
    const fake = typedPageRpc({
      pages: [customer, order, supplier, email, placesOrder],
    });
    renderPage("11111111-1111-4111-8111-111111111111", fake.pages);
    await userEvent.click(
      await screen.findByRole("button", { name: "Add relationship" }),
    );
    await pick(document.body, "Relationship", "Child of");
    await userEvent.click(
      screen.getByRole("combobox", { name: "Relevant asset" }),
    );
    const names = (await screen.findAllByRole("option")).map(
      (option) => option.textContent,
    );
    expect(names).toEqual(["Order · finance", "Supplier · finance"]);
  });

  it("saves a precanned relation and shows it on both classes", async () => {
    const fake = typedPageRpc({ pages: [customer, supplier] });
    const first = renderPage(
      "11111111-1111-4111-8111-111111111111",
      fake.pages,
    );
    await userEvent.click(
      await screen.findByRole("button", { name: "Add relationship" }),
    );
    await pick(document.body, "Relationship", "Child of");
    await pick(document.body, "Relevant asset", "Supplier · finance");
    await userEvent.click(screen.getByRole("button", { name: "Save" }));

    await waitFor(() => expect(fake.linkCreates).toHaveLength(1));
    expect(fake.linkCreates[0]).toMatchObject({
      pageId: "11111111-1111-4111-8111-111111111111",
      category: "CHILD_OF",
      assetId: "44444444-4444-4444-8444-444444444444",
    });
    expect(
      await screen.findByText("Child of", { selector: "td" }),
    ).toBeInTheDocument();
    first.unmount();

    renderPage("44444444-4444-4444-8444-444444444444", fake.pages);
    expect(
      await screen.findByText("Child of", { selector: "td" }),
    ).toBeInTheDocument();
  });

  it("cancelling the draft makes no change", async () => {
    const fake = typedPageRpc({ pages: [customer, supplier] });
    renderPage("11111111-1111-4111-8111-111111111111", fake.pages);
    await userEvent.click(
      await screen.findByRole("button", { name: "Add relationship" }),
    );
    await pick(document.body, "Relationship", "Child of");
    await pick(document.body, "Relevant asset", "Supplier · finance");
    await userEvent.click(screen.getByRole("button", { name: "Cancel" }));
    expect(fake.linkCreates).toHaveLength(0);
    expect(
      screen.queryByRole("combobox", { name: "Relationship" }),
    ).not.toBeInTheDocument();
  });

  it("Create new relationship opens the relationship panel with this class as origin", async () => {
    const fake = typedPageRpc({ pages: [customer, order] });
    renderPage("11111111-1111-4111-8111-111111111111", fake.pages);
    await userEvent.click(
      await screen.findByRole("button", { name: "Add relationship" }),
    );
    await pick(document.body, "Relationship", "Create new relationship");
    const dialog = await dialogOf("Create new relationship");
    expect(dialog).toHaveAccessibleDescription(
      "Creates a new relationship from the selected origin class. It uses that class's domain unless you choose another.",
    );
    await waitFor(() =>
      expect(
        within(dialog).getByRole("combobox", { name: "Origin" }),
      ).toHaveTextContent("Customer"),
    );
    expect(
      within(dialog).getByRole("combobox", { name: "Type" }),
    ).toHaveTextContent("Relationship");
  });

  it("creates a relationship from the panel and shows it on both endpoints", async () => {
    const fake = typedPageRpc({ pages: [customer, order] });
    const first = renderPage(
      "11111111-1111-4111-8111-111111111111",
      fake.pages,
    );
    await userEvent.click(
      await screen.findByRole("button", { name: "Add relationship" }),
    );
    await pick(document.body, "Relationship", "Create new relationship");
    const dialog = await dialogOf("Create new relationship");
    await userEvent.type(
      within(dialog).getByRole("textbox", { name: "Name" }),
      "Places order",
    );
    await waitFor(() =>
      expect(
        within(dialog).getByRole("combobox", { name: "Origin" }),
      ).toHaveTextContent("Customer"),
    );
    await pick(dialog, "Destination", "Order · finance");
    await userEvent.click(within(dialog).getByRole("button", { name: "Save" }));

    await waitFor(() =>
      expect(screen.queryByRole("dialog")).not.toBeInTheDocument(),
    );
    expect(fake.creates[0]).toMatchObject({
      pageType: "RELATIONSHIP",
      origin: "pages/11111111-1111-4111-8111-111111111111",
      destination: "pages/33333333-3333-4333-8333-333333333333",
    });
    expect(
      await screen.findByRole("button", { name: "Places order" }),
    ).toBeInTheDocument();
    first.unmount();

    renderPage("33333333-3333-4333-8333-333333333333", fake.pages);
    expect(
      await screen.findByRole("button", { name: "Places order" }),
    ).toBeInTheDocument();
  });

  it("keeps long relationship cells within a fixed-width wrapping table", async () => {
    const longName = "relationship".repeat(20);
    const fake = typedPageRpc({
      pages: [customer, order, { ...placesOrder, displayName: longName }],
    });
    renderPage("11111111-1111-4111-8111-111111111111", fake.pages);
    const row = (await screen.findByRole("button", { name: longName })).closest(
      "tr",
    ) as HTMLElement;
    const table = row.closest("table") as HTMLElement;
    expect(table).toHaveClass("table-fixed", "w-full");
    for (const cell of within(row).getAllByRole("cell")) {
      expect(cell).toHaveClass("whitespace-normal", "[overflow-wrap:anywhere]");
    }
    expect(within(row).getByRole("button", { name: longName })).toHaveClass(
      "text-left",
      "whitespace-normal",
    );
  });

  it("uses the relationship ID when its name is missing", async () => {
    const fake = typedPageRpc({
      pages: [customer, order, { ...placesOrder, displayName: "" }],
    });
    renderPage("11111111-1111-4111-8111-111111111111", fake.pages);
    expect(
      await screen.findByRole("button", {
        name: "77777777-7777-4777-8777-777777777777",
      }),
    ).toBeInTheDocument();
  });

  it("curated relationship rows open in edit mode and offer no link removal", async () => {
    const fake = typedPageRpc({ pages: [customer, order, placesOrder] });
    renderPage("11111111-1111-4111-8111-111111111111", fake.pages);
    const row = (
      await screen.findByRole("button", { name: "Places order" })
    ).closest("tr") as HTMLElement;
    expect(
      await within(row).findByRole("link", {
        name: "Edit relationship Places order",
      }),
    ).toHaveAttribute(
      "href",
      "/pages/77777777-7777-4777-8777-777777777777?edit=true",
    );
    expect(
      within(row).queryByRole("button", { name: /Remove/ }),
    ).not.toBeInTheDocument();
    expect(fake.linkDeletes).toHaveLength(0);
  });

  it("distinguishes actions for same-named relationships", async () => {
    const second = {
      ...placesOrder,
      id: "88888888-8888-4888-8888-888888888888",
    };
    const fake = typedPageRpc({
      pages: [customer, order, placesOrder, second],
    });
    renderPage("11111111-1111-4111-8111-111111111111", fake.pages);
    expect(
      await screen.findByRole("link", {
        name: "Edit relationship Places order (77777777-7777-4777-8777-777777777777)",
      }),
    ).toBeInTheDocument();
    expect(
      await screen.findByRole("link", {
        name: "Edit relationship Places order (88888888-8888-4888-8888-888888888888)",
      }),
    ).toBeInTheDocument();
  });

  it("offers editing from a relationship row", async () => {
    const fake = typedPageRpc({ pages: [customer, order, placesOrder] });
    const getPage = vi.fn(fake.pages.getPage!);
    renderPage("11111111-1111-4111-8111-111111111111", {
      ...fake.pages,
      getPage,
      listPages: async (request, context) => {
        const response = await fake.pages.listPages!(request, context);
        return {
          ...response,
          pages: response.pages?.map((item) =>
            item.name === `pages/${placesOrder.id}`
              ? { ...item, source: "sources/import" }
              : item,
          ),
        };
      },
    });
    const row = (
      await screen.findByRole("button", { name: "Places order" })
    ).closest("tr") as HTMLElement;
    const action = await within(row).findByRole("link", {
      name: "Edit relationship Places order",
    });
    expect(action).toHaveTextContent("Edit relationship");
    expect(action).toHaveAttribute(
      "href",
      "/pages/77777777-7777-4777-8777-777777777777?edit=true",
    );
    expect(
      getPage.mock.calls.some(([request]) => request.pageId === placesOrder.id),
    ).toBe(false);
  });

  it("styles the relationship page action like other row actions", async () => {
    const fake = typedPageRpc({ pages: [customer, order, placesOrder] });
    renderPage("11111111-1111-4111-8111-111111111111", fake.pages);
    const row = (
      await screen.findByRole("button", { name: "Places order" })
    ).closest("tr") as HTMLElement;
    const action = await within(row).findByRole("link", {
      name: "Edit relationship Places order",
    });
    expect(
      await within(row).findByRole("button", { name: "Order" }),
    ).toHaveClass(
      "text-primary",
      "underline",
      "hover:underline",
      "focus-visible:underline",
    );
    expect(action).toHaveClass(
      "border",
      "hover:bg-accent",
      "focus-visible:ring-[3px]",
    );
  });

  it("a refused link removal keeps the row and shows the refusal", async () => {
    const fake = typedPageRpc({
      pages: [customer, supplier],
      links: [
        {
          pageId: "11111111-1111-4111-8111-111111111111",
          category: "CHILD_OF",
          assetType: "ASSET_TYPE_ACCOUNT_PAGE",
          assetId: "44444444-4444-4444-8444-444444444444",
        },
      ],
    });
    renderPage("11111111-1111-4111-8111-111111111111", {
      ...fake.pages,
      deletePageAssetLink: () => {
        throw new ConnectError("Not allowed to remove", Code.PermissionDenied);
      },
    });
    const row = (
      await screen.findByText("Child of", { selector: "td" })
    ).closest("tr") as HTMLElement;
    await userEvent.click(
      within(row).getByRole("button", { name: "Remove link" }),
    );
    expect(await screen.findByRole("alert")).toHaveTextContent(
      "Not allowed to remove",
    );
    expect(
      within(row).getByRole("button", { name: "Remove link" }),
    ).toBeInTheDocument();
  });

  it("a removal deletes the source link and refreshes both endpoints", async () => {
    const fake = typedPageRpc({
      pages: [customer, supplier],
      links: [
        {
          pageId: "11111111-1111-4111-8111-111111111111",
          category: "CHILD_OF",
          assetType: "ASSET_TYPE_ACCOUNT_PAGE",
          assetId: "44444444-4444-4444-8444-444444444444",
        },
      ],
    });
    const first = renderPage(
      "11111111-1111-4111-8111-111111111111",
      fake.pages,
    );
    const row = (
      await screen.findByText("Child of", { selector: "td" })
    ).closest("tr") as HTMLElement;
    await userEvent.click(
      within(row).getByRole("button", { name: "Remove link" }),
    );
    await waitFor(() =>
      expect(screen.queryByText("Child of", { selector: "td" })).toBeNull(),
    );
    expect(fake.linkDeletes).toEqual([
      {
        pageId: "11111111-1111-4111-8111-111111111111",
        category: "CHILD_OF",
        linkId: "0",
      },
    ]);
    first.unmount();

    renderPage("44444444-4444-4444-8444-444444444444", fake.pages);
    await screen.findByRole("heading", { name: "Relationships" });
    expect(screen.queryByText("Child of", { selector: "td" })).toBeNull();
  });

  it("a Default page offers Related to and Sources, and no functions", async () => {
    const fake = typedPageRpc({ pages: [notes] });
    renderPage("notes", fake.pages);
    await userEvent.click(
      await screen.findByRole("button", { name: "Add relationship" }),
    );
    await userEvent.click(
      screen.getByRole("combobox", { name: "Relationship" }),
    );
    expect(
      (await screen.findAllByRole("option")).map(
        (option) => option.textContent,
      ),
    ).toEqual(["Related to", "Sources"]);
    await userEvent.keyboard("{Escape}");
    await pick(document.body, "Relationship", "Related to");
    await userEvent.click(
      screen.getByRole("combobox", { name: "Relevant asset" }),
    );
    const targets = (await screen.findAllByRole("option")).map(
      (option) => option.textContent ?? "",
    );
    expect(targets).toEqual(["Table or view", "Page", "Web link"]);
    expect(targets.join(" ")).not.toMatch(/function/i);
  });

  it("a related web link must be an absolute https URL", async () => {
    const fake = typedPageRpc({ pages: [notes] });
    renderPage("notes", fake.pages);
    await userEvent.click(
      await screen.findByRole("button", { name: "Add relationship" }),
    );
    await pick(document.body, "Relationship", "Related to");
    await pick(document.body, "Relevant asset", "Web link");
    const link = screen.getByRole("textbox", { name: "Web link" });
    await userEvent.type(link, "javascript:alert(1)");
    expect(screen.getByRole("button", { name: "Save" })).toBeDisabled();

    await userEvent.clear(link);
    await userEvent.type(link, "https://example.org/policy");
    await userEvent.click(screen.getByRole("button", { name: "Save" }));
    await waitFor(() => expect(fake.linkCreates).toHaveLength(1));
    expect(fake.linkCreates[0]).toMatchObject({
      pageId: "notes",
      category: "RELATED_ASSETS",
      assetType: "ASSET_TYPE_EXTERNAL_URL",
      assetId: "https://example.org/policy",
    });
  });
});

describe("class data mappings", () => {
  it("offers tables and views, but no functions, then saves the chosen one", async () => {
    const fake = typedPageRpc({ pages: [customer] });
    renderPage("11111111-1111-4111-8111-111111111111", fake.pages);
    await userEvent.click(
      await screen.findByRole("button", { name: "Add data mapping" }),
    );
    const picker = screen.getByRole("group", { name: "Data mapping" });
    await pick(picker, "Catalog", "main");
    await pick(picker, "Schema", "finance");
    await userEvent.click(
      within(picker).getByRole("combobox", { name: "Asset" }),
    );
    const assets = (await screen.findAllByRole("option")).map(
      (option) => option.textContent,
    );
    expect(assets).toEqual(
      expect.arrayContaining(["customers", "customer_metrics"]),
    );
    expect(assets).not.toContain("normalize_email");
    await userEvent.click(screen.getByRole("option", { name: "customers" }));
    await userEvent.click(
      within(picker).getByRole("button", { name: "Save data mapping" }),
    );

    await waitFor(() => expect(fake.linkCreates).toHaveLength(1));
    expect(fake.linkCreates[0]).toMatchObject({
      pageId: "11111111-1111-4111-8111-111111111111",
      category: "DATA_MAPPING",
      assetType: "ASSET_TYPE_UC_TABLE",
      assetId: "main.finance.customers",
    });
    expect(
      await screen.findByRole("button", {
        name: "Remove data mapping main.finance.customers",
      }),
    ).toBeInTheDocument();
  });

  it("offers no external URL or page target for a mapping", async () => {
    const fake = typedPageRpc({ pages: [customer] });
    renderPage("11111111-1111-4111-8111-111111111111", fake.pages);
    await userEvent.click(
      await screen.findByRole("button", { name: "Add data mapping" }),
    );
    const picker = screen.getByRole("group", { name: "Data mapping" });
    expect(
      within(picker).queryByRole("combobox", { name: "Target" }),
    ).not.toBeInTheDocument();
    expect(within(picker).queryByRole("textbox")).not.toBeInTheDocument();
  });

  it("a refused mapping removal keeps the row, and success removes it", async () => {
    const fake = typedPageRpc({ pages: [customer], links: [tableLink] });
    const inner = fake.pages.deletePageAssetLink!;
    let refuse = true;
    const first = renderPage("11111111-1111-4111-8111-111111111111", {
      ...fake.pages,
      deletePageAssetLink: (request, context) => {
        if (refuse) {
          refuse = false;
          throw new ConnectError(
            "Not allowed to remove",
            Code.PermissionDenied,
          );
        }
        return inner(request, context);
      },
    });
    await userEvent.click(
      await screen.findByRole("button", {
        name: "Remove data mapping main.finance.customers",
      }),
    );
    expect(await screen.findByRole("alert")).toHaveTextContent(
      "Not allowed to remove",
    );
    expect(
      screen.getByRole("button", {
        name: "Remove data mapping main.finance.customers",
      }),
    ).toBeInTheDocument();

    await userEvent.click(
      screen.getByRole("button", {
        name: "Remove data mapping main.finance.customers",
      }),
    );
    await waitFor(() =>
      expect(
        screen.queryByRole("button", {
          name: "Remove data mapping main.finance.customers",
        }),
      ).toBeNull(),
    );
    expect(fake.linkDeletes).toEqual([
      {
        pageId: "11111111-1111-4111-8111-111111111111",
        category: "DATA_MAPPING",
        linkId: "0",
      },
    ]);
    first.unmount();
  });
});

describe("page and preview authoring", () => {
  it("a class offers editing and mapping actions", async () => {
    const fake = typedPageRpc({
      pages: [{ ...customer }],
      links: [tableLink],
    });
    renderPage(customer.id, fake.pages);
    expect(
      await screen.findByRole("link", { name: "main.finance.customers" }),
    ).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Add property" })).toBeVisible();
    expect(
      screen.getByRole("button", { name: "Add relationship" }),
    ).toBeVisible();
    expect(
      screen.getByRole("button", { name: "Add data mapping" }),
    ).toBeVisible();
    expect(
      screen.getByRole("button", { name: /Remove data mapping/ }),
    ).toBeVisible();
    expect(screen.getByRole("button", { name: "Edit" })).toBeVisible();
  });

  it("creates a curated property on a class and refreshes its table", async () => {
    const fake = typedPageRpc({
      pages: [{ ...customer }],
    });
    renderPage(customer.id, fake.pages);
    const add = await screen.findByRole("button", { name: "Add property" });
    await userEvent.click(add);
    const dialog = await dialogOf("Add property");
    await waitFor(() =>
      expect(
        within(dialog).getByRole("combobox", { name: "Applies to" }),
      ).toHaveTextContent("Customer"),
    );
    await userEvent.type(
      within(dialog).getByRole("textbox", { name: "Name" }),
      "Email address",
    );
    await pick(dialog, "Datatype", "String");
    await userEvent.click(within(dialog).getByRole("button", { name: "Save" }));
    await waitFor(() =>
      expect(screen.queryByRole("dialog")).not.toBeInTheDocument(),
    );
    expect(fake.creates).toHaveLength(1);
    expect(fake.creates[0].requestId).toMatch(/^[0-9a-f-]{36}$/i);
    expect(withoutRequestId(fake.creates[0])).toEqual({
      domain: "domains/finance",
      displayName: "Email address",
      pageType: "PROPERTY",
      datatype: "STRING",
      appliesTo: "pages/11111111-1111-4111-8111-111111111111",
    });
    expect(
      await screen.findByRole("button", { name: "Email address" }),
    ).toBeVisible();
    await waitFor(() => expect(add).toHaveFocus());
  });

  it("creates a relationship on a class and refreshes its box", async () => {
    const fake = typedPageRpc({
      pages: [{ ...customer }, order],
    });
    renderPage(customer.id, fake.pages);
    const add = await screen.findByRole("button", { name: "Add relationship" });
    await userEvent.click(add);
    await pick(document.body, "Relationship", "Create new relationship");
    const dialog = await dialogOf("Create new relationship");
    await waitFor(() =>
      expect(
        within(dialog).getByRole("combobox", { name: "Origin" }),
      ).toHaveTextContent("Customer"),
    );
    await userEvent.type(
      within(dialog).getByRole("textbox", { name: "Name" }),
      "Places order",
    );
    await pick(dialog, "Destination", "Order · finance");
    await userEvent.click(within(dialog).getByRole("button", { name: "Save" }));
    await waitFor(() =>
      expect(screen.queryByRole("dialog")).not.toBeInTheDocument(),
    );
    expect(fake.creates).toHaveLength(1);
    expect(withoutRequestId(fake.creates[0])).toEqual({
      domain: "domains/finance",
      displayName: "Places order",
      pageType: "RELATIONSHIP",
      origin: "pages/11111111-1111-4111-8111-111111111111",
      destination: "pages/33333333-3333-4333-8333-333333333333",
    });
    expect(fake.linkCreates).toHaveLength(0);
    expect(
      await screen.findByRole("button", { name: "Places order" }),
    ).toBeVisible();
    await waitFor(() => expect(add).toHaveFocus());
  });

  it.each([{ ...notes, pageType: "DEFAULT" }, email, placesOrder])(
    "a $pageType page offers Edit and relationship actions",
    async (item) => {
      const fake = typedPageRpc({
        pages: [customer, order, { ...item }],
      });
      renderPage(item.id, fake.pages);
      await screen.findByRole("heading", { name: item.displayName });
      expect(
        screen.getByRole("button", { name: "Add relationship" }),
      ).toBeInTheDocument();
      expect(screen.getByRole("button", { name: "Edit" })).toBeInTheDocument();
    },
  );

  it("publishes and unpublishes a class using state-only updates", async () => {
    const fake = typedPageRpc({
      pages: [{ ...customer, state: PageState.DRAFT }],
    });
    const requests: unknown[] = [];
    const update = fake.pages.updatePage!;
    renderPage(customer.id, {
      ...fake.pages,
      updatePage: (request, context) => {
        requests.push(toJson(UpdatePageRequestSchema, request));
        return update(request, context);
      },
    });
    await userEvent.click(
      await screen.findByRole("button", { name: "Publish" }),
    );
    await userEvent.click(
      await screen.findByRole("button", { name: "Unpublish" }),
    );
    await screen.findByRole("button", { name: "Publish" });
    expect(requests).toEqual([
      { pageId: customer.id, state: "PAGE_STATE_PUBLISHED" },
      { pageId: customer.id, state: "PAGE_STATE_DRAFT" },
    ]);
  });

  it("the preview of a class offers Edit", async () => {
    const fake = typedPageRpc({
      pages: [{ ...customer }, email],
    });
    renderPage(email.id, fake.pages);
    await userEvent.click(
      await screen.findByRole("button", { name: "Customer" }),
    );
    const dialog = await dialogOf("Preview: Customer");
    await within(dialog).findByRole("link", { name: "Open page" });
    expect(
      within(dialog).getByRole("link", { name: "Edit" }),
    ).toBeInTheDocument();
  });

  it("the preview of a curated property offers Edit to its page", async () => {
    const fake = typedPageRpc({ pages: [customer, email] });
    renderPage("11111111-1111-4111-8111-111111111111", fake.pages);
    await userEvent.click(await screen.findByRole("button", { name: "Email" }));
    const dialog = await dialogOf("Preview: Email");
    expect(
      await within(dialog).findByRole("link", { name: "Edit" }),
    ).toHaveAttribute("href", "/pages/email?edit=true");
  });

  it("the preview of a property offers Edit", async () => {
    const fake = typedPageRpc({
      pages: [customer, { ...email }],
    });
    renderPage("11111111-1111-4111-8111-111111111111", fake.pages);
    await userEvent.click(await screen.findByRole("button", { name: "Email" }));
    const dialog = await dialogOf("Preview: Email");
    await within(dialog).findByRole("link", { name: "Open page" });
    expect(
      within(dialog).getByRole("link", { name: "Edit" }),
    ).toBeInTheDocument();
  });

  it("an edit request opens the real editor with the saved type locked", async () => {
    const fake = typedPageRpc({ pages: [customer, email] });
    renderPage("email", fake.pages, { initialEditing: true });
    expect(
      await screen.findByRole("button", { name: "Save" }),
    ).toBeInTheDocument();
    expect(screen.getByRole("combobox", { name: "Type" })).toBeDisabled();
    expect(screen.getByRole("combobox", { name: "Type" })).toHaveTextContent(
      "Property",
    );
  });

  it("cancelling an edit requested from a preview clears the edit route", async () => {
    navigateMock.mockClear();
    const fake = typedPageRpc({ pages: [customer, email] });
    renderPage(email.id, fake.pages, { initialEditing: true });
    await userEvent.click(
      await screen.findByRole("button", { name: "Cancel" }),
    );
    expect(navigateMock).toHaveBeenCalledWith({
      to: "/pages/$page",
      params: { page: "email" },
      search: {},
      replace: true,
    });
    expect(screen.getByRole("heading", { name: "Email" })).toHaveFocus();
  });

  it("an edit request is ignored for an unreadable page", async () => {
    const denied = typedPageRpc({
      pages: [customer, email],
      forbidden: ["email"],
    });
    renderPage("email", denied.pages, { initialEditing: true });
    await screen.findByText("Page not found");
    expect(screen.queryByRole("button", { name: "Save" })).toBeNull();
  });
});

describe("authoring refusals and menus", () => {
  it("a refused mapping add keeps the picker, and Cancel closes it", async () => {
    const fake = typedPageRpc({ pages: [customer] });
    renderPage("11111111-1111-4111-8111-111111111111", {
      ...fake.pages,
      createPageAssetLink: () => {
        throw new ConnectError("Mapping refused", Code.PermissionDenied);
      },
    });
    await userEvent.click(
      await screen.findByRole("button", { name: "Add data mapping" }),
    );
    const picker = screen.getByRole("group", { name: "Data mapping" });
    await pick(picker, "Catalog", "main");
    await pick(picker, "Schema", "finance");
    await pick(picker, "Asset", "customers");
    await userEvent.click(
      within(picker).getByRole("button", { name: "Save data mapping" }),
    );
    expect(await screen.findByRole("alert")).toHaveTextContent(
      "Mapping refused",
    );
    expect(
      screen.getByRole("group", { name: "Data mapping" }),
    ).toBeInTheDocument();

    await userEvent.click(
      within(screen.getByRole("group", { name: "Data mapping" })).getByRole(
        "button",
        { name: "Cancel" },
      ),
    );
    expect(
      screen.queryByRole("group", { name: "Data mapping" }),
    ).not.toBeInTheDocument();
  });

  it("a refused relationship save keeps the draft and its choices", async () => {
    const fake = typedPageRpc({ pages: [customer, supplier] });
    renderPage("11111111-1111-4111-8111-111111111111", {
      ...fake.pages,
      createPageAssetLink: () => {
        throw new ConnectError("Relationship refused", Code.PermissionDenied);
      },
    });
    await userEvent.click(
      await screen.findByRole("button", { name: "Add relationship" }),
    );
    await pick(document.body, "Relationship", "Child of");
    await pick(document.body, "Relevant asset", "Supplier · finance");
    await userEvent.click(screen.getByRole("button", { name: "Save" }));

    expect(await screen.findByRole("alert")).toHaveTextContent(
      "Relationship refused",
    );
    expect(
      screen.getByRole("group", { name: "New relationship" }),
    ).toBeInTheDocument();
    expect(
      screen.getByRole("combobox", { name: "Relationship" }),
    ).toHaveTextContent("Child of");
  });

  it("a relationship page offers its two relations", async () => {
    const fake = typedPageRpc({ pages: [customer, order, placesOrder] });
    renderPage("77777777-7777-4777-8777-777777777777", fake.pages);
    await userEvent.click(
      await screen.findByRole("button", { name: "Add relationship" }),
    );
    await userEvent.click(
      screen.getByRole("combobox", { name: "Relationship" }),
    );
    expect(
      (await screen.findAllByRole("option")).map(
        (option) => option.textContent,
      ),
    ).toEqual([
      "Child relationship of",
      "Equivalent relationship",
      "Related to",
      "Sources",
    ]);
  });
});

describe("create panel domain and focus", () => {
  it("follows the chosen class domain and displays it if domains fail", async () => {
    const fake = typedPageRpc({ pages: [customer, salesSupplier] });
    renderWithProviders(
      <TypedPageCreatePanel
        kind="PROPERTY"
        classPage={create(PageSchema, {
          name: "pages/11111111-1111-4111-8111-111111111111",
          domain: "domains/finance",
          displayName: "Customer",
        })}
        onClose={() => {}}
        onCreated={() => {}}
      />,
      {
        rpc: {
          pages: fake.pages,
          domains: {
            listDomains: () => {
              throw new ConnectError("Domains unavailable", Code.Unavailable);
            },
          },
        },
        client: makeQueryClient(),
      },
    );
    const dialog = await dialogOf("Add property");
    await pick(dialog, "Applies to", "Supplier · sales");
    expect(
      await within(dialog).findByText("domains/sales"),
    ).toBeInTheDocument();
    await userEvent.type(
      within(dialog).getByRole("textbox", { name: "Name" }),
      "Email address",
    );
    await pick(dialog, "Datatype", "String");
    await userEvent.click(within(dialog).getByRole("button", { name: "Save" }));
    await waitFor(() => expect(fake.creates).toHaveLength(1));
    expect(fake.creates[0].domain).toBe("domains/sales");
  });
  it("prefills the domain from the class", async () => {
    const fake = typedPageRpc({ pages: [customer, order] });
    renderPage("11111111-1111-4111-8111-111111111111", fake.pages);
    await userEvent.click(
      await screen.findByRole("button", { name: "Add property" }),
    );
    const dialog = await dialogOf("Add property");
    expect(
      await within(dialog).findByRole("combobox", { name: "Domain" }),
    ).toHaveTextContent("finance");
  });

  it("moves the domain with a class in another domain, and sends the exact request", async () => {
    const fake = typedPageRpc({ pages: [customer, salesSupplier] });
    renderPage("11111111-1111-4111-8111-111111111111", fake.pages);
    await userEvent.click(
      await screen.findByRole("button", { name: "Add property" }),
    );
    const dialog = await dialogOf("Add property");
    await userEvent.type(
      within(dialog).getByRole("textbox", { name: "Name" }),
      "Email address",
    );
    await pick(dialog, "Applies to", "Supplier · sales");
    await waitFor(() =>
      expect(
        within(dialog).getByRole("combobox", { name: "Domain" }),
      ).toHaveTextContent("sales"),
    );
    await pick(dialog, "Datatype", "String");
    await userEvent.click(within(dialog).getByRole("button", { name: "Save" }));

    await waitFor(() =>
      expect(screen.queryByRole("dialog")).not.toBeInTheDocument(),
    );
    expect(fake.creates).toHaveLength(1);
    expect(withoutRequestId(fake.creates[0])).toEqual({
      domain: "domains/sales",
      displayName: "Email address",
      pageType: "PROPERTY",
      datatype: "STRING",
      appliesTo: "pages/44444444-4444-4444-8444-444444444444",
    });
  });

  it("keeps a domain the user picked when the class changes", async () => {
    const fake = typedPageRpc({ pages: [customer, order, salesSupplier] });
    renderPage("11111111-1111-4111-8111-111111111111", fake.pages);
    await userEvent.click(
      await screen.findByRole("button", { name: "Add property" }),
    );
    const dialog = await dialogOf("Add property");
    await userEvent.type(
      within(dialog).getByRole("textbox", { name: "Name" }),
      "Email address",
    );
    await pick(dialog, "Domain", "sales");
    await pick(dialog, "Applies to", "Order · finance");
    expect(
      within(dialog).getByRole("combobox", { name: "Domain" }),
    ).toHaveTextContent("sales");
    await pick(dialog, "Datatype", "String");
    await userEvent.click(within(dialog).getByRole("button", { name: "Save" }));

    await waitFor(() => expect(fake.creates).toHaveLength(1));
    expect(withoutRequestId(fake.creates[0])).toMatchObject({
      domain: "domains/sales",
      appliesTo: "pages/33333333-3333-4333-8333-333333333333",
    });
  });

  it("a new relationship's origin moves the domain with its class", async () => {
    const fake = typedPageRpc({ pages: [customer, order, salesSupplier] });
    renderPage("11111111-1111-4111-8111-111111111111", fake.pages);
    await userEvent.click(
      await screen.findByRole("button", { name: "Add relationship" }),
    );
    await pick(document.body, "Relationship", "Create new relationship");
    const dialog = await dialogOf("Create new relationship");
    expect(
      await within(dialog).findByRole("combobox", { name: "Domain" }),
    ).toHaveTextContent("finance");
    await pick(dialog, "Origin", "Supplier · sales");
    await waitFor(() =>
      expect(
        within(dialog).getByRole("combobox", { name: "Domain" }),
      ).toHaveTextContent("sales"),
    );
  });

  it("returns focus to the Add property button after a successful save", async () => {
    const fake = typedPageRpc({ pages: [customer] });
    renderPage("11111111-1111-4111-8111-111111111111", fake.pages);
    const add = await screen.findByRole("button", { name: "Add property" });
    add.focus();
    await userEvent.keyboard("{Enter}");
    const dialog = await dialogOf("Add property");
    await userEvent.type(
      within(dialog).getByRole("textbox", { name: "Name" }),
      "Email address",
    );
    await pick(dialog, "Datatype", "String");
    await userEvent.click(within(dialog).getByRole("button", { name: "Save" }));
    await waitFor(() =>
      expect(screen.queryByRole("dialog")).not.toBeInTheDocument(),
    );
    await waitFor(() => expect(add).toHaveFocus());
  });

  it("returns focus to Add relationship after a relationship is created", async () => {
    const fake = typedPageRpc({ pages: [customer, order] });
    renderPage("11111111-1111-4111-8111-111111111111", fake.pages);
    const add = await screen.findByRole("button", { name: "Add relationship" });
    await userEvent.click(add);
    await pick(document.body, "Relationship", "Create new relationship");
    const dialog = await dialogOf("Create new relationship");
    await userEvent.type(
      within(dialog).getByRole("textbox", { name: "Name" }),
      "Places order",
    );
    await pick(dialog, "Destination", "Order · finance");
    await userEvent.click(within(dialog).getByRole("button", { name: "Save" }));
    await waitFor(() =>
      expect(screen.queryByRole("dialog")).not.toBeInTheDocument(),
    );
    await waitFor(() => expect(add).toHaveFocus());
  });

  it("returns focus to Add relationship when a new relationship is cancelled", async () => {
    const fake = typedPageRpc({ pages: [customer, order] });
    renderPage("11111111-1111-4111-8111-111111111111", fake.pages);
    const add = await screen.findByRole("button", { name: "Add relationship" });
    await userEvent.click(add);
    await pick(document.body, "Relationship", "Create new relationship");
    const dialog = await dialogOf("Create new relationship");
    await userEvent.click(
      within(dialog).getByRole("button", { name: "Cancel" }),
    );
    await waitFor(() =>
      expect(screen.queryByRole("dialog")).not.toBeInTheDocument(),
    );
    await waitFor(() => expect(add).toHaveFocus());
    expect(fake.creates).toHaveLength(0);
  });
});

describe("pages with links", () => {
  it("a class offers link removal for its own links", async () => {
    const fake = typedPageRpc({
      pages: [{ ...customer }, order, supplier],
      links: [
        {
          pageId: "11111111-1111-4111-8111-111111111111",
          category: "CHILD_OF",
          assetType: "ASSET_TYPE_ACCOUNT_PAGE",
          assetId: "33333333-3333-4333-8333-333333333333",
        },
        {
          pageId: "44444444-4444-4444-8444-444444444444",
          category: "EQUIVALENT_TO",
          assetType: "ASSET_TYPE_ACCOUNT_PAGE",
          assetId: "11111111-1111-4111-8111-111111111111",
        },
        {
          pageId: "11111111-1111-4111-8111-111111111111",
          category: "SOURCE",
          assetType: "ASSET_TYPE_EXTERNAL_URL",
          assetId: "https://example.org/customer",
        },
        {
          pageId: "11111111-1111-4111-8111-111111111111",
          category: "RELATED_ASSETS",
          assetType: "ASSET_TYPE_UC_TABLE",
          assetId: "main.finance.customers",
        },
      ],
    });
    renderPage("11111111-1111-4111-8111-111111111111", fake.pages);
    expect(
      await screen.findByText("Child of", { selector: "td" }),
    ).toBeInTheDocument();
    expect(
      screen.getByText("Equivalent to", { selector: "td" }),
    ).toBeInTheDocument();
    expect(
      screen.getByRole("link", { name: "main.finance.customers" }),
    ).toBeInTheDocument();
    expect(
      screen.getByRole("link", { name: "https://example.org/customer" }),
    ).toBeInTheDocument();
    expect(
      screen.getAllByRole("button", { name: "Remove link" }).length,
    ).toBeGreaterThan(0);
    expect(
      screen.queryByRole("button", { name: /Remove data mapping/ }),
    ).not.toBeInTheDocument();
    expect(fake.linkDeletes).toHaveLength(0);
  });
});
