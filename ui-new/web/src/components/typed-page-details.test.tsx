import { describe, expect, it, vi } from "vitest";
import { act, screen, waitFor, within } from "@testing-library/react";
import { create } from "@bufbuild/protobuf";
import { Code, ConnectError } from "@connectrpc/connect";
import { PageSchema } from "@/gen/uc/v1/page_pb";
import ClassPageSections from "@/components/ClassPageSections";
import userEvent from "@testing-library/user-event";
import { makeQueryClient, renderWithProviders } from "@/test/providers";
import {
  typedPageRpc,
  type FakeLink,
  type FakePage,
} from "@/test/typedPageFakes";

vi.mock("@tanstack/react-router", () => import("@/test/tanstack-router-mock"));

import PageDetails from "@/pages/PageDetails";

const customer: FakePage = {
  id: "11111111-1111-4111-8111-111111111111",
  displayName: "Customer",
  pageType: "CLASS",
  description: "A buyer of goods.",
  body: "Customer body.",
};
const order: FakePage = {
  id: "33333333-3333-4333-8333-333333333333",
  displayName: "Order",
  pageType: "CLASS",
  description: "A purchase.",
};
const supplier: FakePage = {
  id: "44444444-4444-4444-8444-444444444444",
  displayName: "Supplier",
  pageType: "CLASS",
  description: "A seller.",
};

const propertyOf = (
  id: string,
  displayName: string,
  fields: Partial<FakePage> = {},
): FakePage => ({
  id,
  displayName,
  pageType: "PROPERTY",
  appliesTo: "pages/11111111-1111-4111-8111-111111111111",
  datatype: "STRING",
  ...fields,
});

const rowOf = (name: string) =>
  screen.getByRole("button", { name }).closest("tr") as HTMLElement;
const cellsOf = (name: string) => within(rowOf(name)).getAllByRole("cell");
const relationshipButtons = () =>
  screen
    .queryAllByRole("button", { name: /^(Places order|Buys from|Same as)$/ })
    .map((button) => button.textContent);

describe("class page properties and mappings", () => {
  it("class_mappings_render_table_links", async () => {
    const fake = typedPageRpc({
      pages: [
        customer,
        propertyOf("email", "Email", {
          dataMapping: {
            assetType: "ASSET_TYPE_UC_TABLE",
            assetId: "main.crm.customers",
          },
          column: "email_address",
          description: "Contact address.",
        }),
        propertyOf("normalized", "Normalized email", {
          dataMapping: {
            assetType: "ASSET_TYPE_UC_TABLE",
            assetId: "main.crm.normalize_email",
          },
        }),
      ],
      links: [
        {
          pageId: "11111111-1111-4111-8111-111111111111",
          category: "DATA_MAPPING",
          assetType: "ASSET_TYPE_UC_TABLE",
          assetId: "main.crm.customers",
        },
        {
          pageId: "11111111-1111-4111-8111-111111111111",
          category: "DATA_MAPPING",
          assetType: "ASSET_TYPE_UC_TABLE",
          assetId: "main.crm.normalize_email",
        },
      ],
    });
    renderWithProviders(
      <PageDetails pageId="11111111-1111-4111-8111-111111111111" />,
      {
        rpc: { pages: fake.pages },
      },
    );

    await waitFor(() =>
      expect(
        screen.getAllByRole("link", { name: "main.crm.customers" }),
      ).toHaveLength(2),
    );
    const body = await screen.findByText("Customer body.", {
      selector: "pre",
    });
    expect(body).toHaveClass("[overflow-wrap:anywhere]");
    expect(body).not.toHaveClass("break-words");
    for (const link of screen.getAllByRole("link", {
      name: "main.crm.customers",
    })) {
      expect(link).toHaveAttribute("href", "/catalog/main/crm/table/customers");
    }
    for (const link of screen.getAllByRole("link", {
      name: "main.crm.normalize_email",
    })) {
      expect(link).toHaveAttribute(
        "href",
        "/catalog/main/crm/table/normalize_email",
      );
    }
    const email = await screen.findByRole("button", { name: "Email" });
    expect(email.closest("tr")).toBeInTheDocument();
    expect(cellsOf("Email")[1]).toHaveTextContent(/^String$/);
    expect(cellsOf("Email")[2]).toContainElement(
      within(cellsOf("Email")[2]).getByRole("link", {
        name: "main.crm.customers",
      }),
    );
    expect(cellsOf("Email")[3]).toHaveTextContent(/^email_address$/);
    expect(cellsOf("Email")[4]).toHaveTextContent(/^Contact address\.$/);
    expect(cellsOf("Email")[4]).toHaveClass("[overflow-wrap:anywhere]");
    expect(cellsOf("Email")[4]).not.toHaveClass("break-words");
  });

  it("properties_sort_by_mapping_unmapped_last", async () => {
    const fake = typedPageRpc({
      pages: [
        customer,
        propertyOf("zeta", "Zeta", {
          dataMapping: {
            assetType: "ASSET_TYPE_UC_TABLE",
            assetId: "main.sales.orders",
          },
        }),
        propertyOf("unmapped", "Unmapped"),
        propertyOf("beta", "Beta", {
          dataMapping: {
            assetType: "ASSET_TYPE_UC_TABLE",
            assetId: "main.crm.customers",
          },
        }),
        propertyOf("alpha", "Alpha", {
          dataMapping: {
            assetType: "ASSET_TYPE_UC_TABLE",
            assetId: "main.crm.customers",
          },
        }),
      ],
    });
    renderWithProviders(
      <PageDetails pageId="11111111-1111-4111-8111-111111111111" />,
      {
        rpc: { pages: fake.pages },
      },
    );

    const propertyNames = () =>
      screen
        .queryAllByRole("button", { name: /^(Alpha|Beta|Zeta|Unmapped)$/ })
        .map((button) => button.textContent);
    await waitFor(() =>
      expect(propertyNames()).toEqual(["Alpha", "Beta", "Zeta", "Unmapped"]),
    );
    expect(cellsOf("Unmapped")[2]).toHaveTextContent(/^—$/);
    expect(cellsOf("Unmapped")[3]).toHaveTextContent(/^—$/);
    expect(
      cellsOf("Unmapped")[3].querySelector('[data-slot="tooltip-trigger"]'),
    ).toBeNull();
    expect(cellsOf("Unmapped")[4]).toHaveTextContent(/^—$/);
  });

  it("hides unreadable table mappings and their columns", async () => {
    const fake = typedPageRpc({
      pages: [
        customer,
        propertyOf("hidden-table", "Hidden table", {
          dataMapping: {
            assetType: "ASSET_TYPE_UC_TABLE",
            assetId: "main.crm.hidden_table",
          },
          column: "secret_column",
        }),
        propertyOf("hidden-function", "Hidden function", {
          dataMapping: {
            assetType: "ASSET_TYPE_UC_TABLE",
            assetId: "main.crm.hidden_function",
          },
          column: "secret_function_column",
        }),
      ],
      unreadableAssets: ["main.crm.hidden_table", "main.crm.hidden_function"],
    });
    renderWithProviders(
      <PageDetails pageId="11111111-1111-4111-8111-111111111111" />,
      { rpc: { pages: fake.pages } },
    );
    await screen.findByRole("button", { name: "Hidden table" });
    for (const name of ["Hidden table", "Hidden function"]) {
      expect(cellsOf(name)[2]).toHaveTextContent(/^—$/);
      expect(cellsOf(name)[3]).toHaveTextContent(/^—$/);
    }
    expect(screen.queryByText(/secret_/)).toBeNull();
    expect(screen.queryByText(/main\.crm\.hidden_/)).toBeNull();
  });

  it("redacted_mapping_hides_column", async () => {
    const fake = typedPageRpc({
      pages: [
        customer,
        propertyOf("tax", "Tax code", { column: "tax_code_hash" }),
      ],
    });
    renderWithProviders(
      <PageDetails pageId="11111111-1111-4111-8111-111111111111" />,
      {
        rpc: { pages: fake.pages },
      },
    );

    await waitFor(() =>
      expect(cellsOf("Tax code")[2]).toHaveTextContent(/^—$/),
    );
    expect(cellsOf("Tax code")[3]).toHaveTextContent(/^—$/);
    expect(screen.queryByText("tax_code_hash")).not.toBeInTheDocument();
  });
});

describe("class page relationships", () => {
  const relationshipFixtures = (): FakePage[] => [
    customer,
    order,
    supplier,
    {
      id: "77777777-7777-4777-8777-777777777777",
      displayName: "Places order",
      pageType: "RELATIONSHIP",
      origin: "pages/11111111-1111-4111-8111-111111111111",
      destination: "pages/33333333-3333-4333-8333-333333333333",
    },
    {
      id: "88888888-8888-4888-8888-888888888888",
      displayName: "Buys from",
      pageType: "RELATIONSHIP",
      origin: "pages/44444444-4444-4444-8444-444444444444",
      destination: "pages/11111111-1111-4111-8111-111111111111",
    },
    {
      id: "99999999-9999-4999-8999-999999999999",
      displayName: "Same as",
      pageType: "RELATIONSHIP",
      origin: "pages/11111111-1111-4111-8111-111111111111",
      destination: "pages/11111111-1111-4111-8111-111111111111",
    },
  ];

  it.each(["Places order", "Buys from", "Same as"])(
    "relationship preview %s has a visible link and focus affordance",
    async (name) => {
      const fake = typedPageRpc({ pages: relationshipFixtures() });
      renderWithProviders(
        <PageDetails pageId="11111111-1111-4111-8111-111111111111" />,
        { rpc: { pages: fake.pages } },
      );

      const button = await screen.findByRole("button", { name });
      // The test DOM cannot measure visual styling; assert the utility classes.
      expect(button).toHaveClass(
        "underline",
        "underline-offset-2",
        "focus-visible:rounded-sm",
        "focus-visible:outline-none",
        "focus-visible:ring-2",
        "focus-visible:ring-ring",
        "whitespace-normal",
        "[overflow-wrap:anywhere]",
      );
      expect(button).not.toHaveClass("break-words");
    },
  );

  it("relationships_reflect_both_directions_and_dedupe", async () => {
    const fake = typedPageRpc({ pages: relationshipFixtures() });
    const { unmount } = renderWithProviders(
      <PageDetails pageId="11111111-1111-4111-8111-111111111111" />,
      { rpc: { pages: fake.pages } },
    );

    await waitFor(() =>
      expect(relationshipButtons()).toEqual([
        "Places order",
        "Same as",
        "Buys from",
      ]),
    );
    await waitFor(() => {
      expect(cellsOf("Places order")[1]).toHaveTextContent(/^Order$/);
      expect(cellsOf("Places order")[2]).toHaveTextContent(
        /^Customer → Order$/,
      );
      expect(cellsOf("Buys from")[1]).toHaveTextContent(/^Supplier$/);
      expect(cellsOf("Buys from")[2]).toHaveTextContent(
        /^Supplier → Customer$/,
      );
      expect(cellsOf("Same as")[1]).toHaveTextContent(/^Customer$/);
      expect(cellsOf("Same as")[2]).toHaveTextContent(/^Customer → Customer$/);
    });
    unmount();

    // The destination's screen names the same origin and destination.
    renderWithProviders(
      <PageDetails pageId="33333333-3333-4333-8333-333333333333" />,
      {
        rpc: { pages: fake.pages },
      },
    );
    await waitFor(() =>
      expect(cellsOf("Places order")[2]).toHaveTextContent(
        /^Customer → Order$/,
      ),
    );
    expect(cellsOf("Places order")[1]).toHaveTextContent(/^Customer$/);
  });

  it("precanned_links_reflect_incoming_without_reverse_write", async () => {
    const createLink = vi.fn(() => ({}));
    const fake = typedPageRpc({
      pages: [
        customer,
        {
          ...order,
          id: "55555555-5555-4555-8555-555555555555",
          displayName: "Party",
        },
        {
          id: "66666666-6666-4666-8666-666666666666",
          displayName: "Partner",
          pageType: "CLASS",
        },
      ],
      links: [
        {
          pageId: "11111111-1111-4111-8111-111111111111",
          category: "CHILD_OF",
          assetType: "ASSET_TYPE_ACCOUNT_PAGE",
          assetId: "pages/55555555-5555-4555-8555-555555555555",
        },
        {
          pageId: "66666666-6666-4666-8666-666666666666",
          category: "REPLACES",
          assetType: "ASSET_TYPE_ACCOUNT_PAGE",
          assetId: "11111111-1111-4111-8111-111111111111",
        },
      ],
    });
    renderWithProviders(
      <PageDetails pageId="11111111-1111-4111-8111-111111111111" />,
      {
        rpc: { pages: { ...fake.pages, createPageAssetLink: createLink } },
      },
    );

    const childOf = await screen.findByText("Child of");
    const replaces = await screen.findByText("Replaces");
    const cellsIn = (row: HTMLElement) => within(row).getAllByRole("cell");
    await waitFor(() => {
      expect(
        cellsIn(childOf.closest("tr") as HTMLElement)[2],
      ).toHaveTextContent(/^Customer → Party$/);
      expect(
        cellsIn(replaces.closest("tr") as HTMLElement)[1],
      ).toHaveTextContent(/^Partner$/);
      expect(
        cellsIn(replaces.closest("tr") as HTMLElement)[2],
      ).toHaveTextContent(/^Partner → Customer$/);
    });
    expect(createLink).not.toHaveBeenCalled();
  });

  it("unreadable_reference_is_generic", async () => {
    const fake = typedPageRpc({
      pages: [
        customer,
        {
          id: "owns",
          displayName: "Owns",
          pageType: "RELATIONSHIP",
          origin: "pages/11111111-1111-4111-8111-111111111111",
          destination: "pages/hidden-class",
        },
        {
          id: "ghosted",
          displayName: "Ghosted",
          pageType: "RELATIONSHIP",
          origin: "pages/missing-class",
          destination: "pages/11111111-1111-4111-8111-111111111111",
        },
      ],
      forbidden: ["hidden-class"],
    });
    renderWithProviders(
      <PageDetails pageId="11111111-1111-4111-8111-111111111111" />,
      {
        rpc: { pages: fake.pages },
      },
    );

    await waitFor(() =>
      expect(cellsOf("Owns")[2]).toHaveTextContent(
        /^Customer → Unavailable page$/,
      ),
    );
    expect(cellsOf("Owns")[1]).toHaveTextContent(/^Unavailable page$/);
    expect(cellsOf("Ghosted")[2]).toHaveTextContent(
      /^Unavailable page → Customer$/,
    );
  });

  it("relationship_read_failure_keeps_other_rows", async () => {
    const fake = typedPageRpc({
      pages: [
        customer,
        {
          ...order,
          id: "66666666-6666-4666-8666-666666666666",
          displayName: "Partner",
        },
      ],
      links: [
        {
          pageId: "66666666-6666-4666-8666-666666666666",
          category: "REPLACES",
          assetType: "ASSET_TYPE_ACCOUNT_PAGE",
          assetId: "11111111-1111-4111-8111-111111111111",
        },
      ],
      failList: (call) => call.destination !== undefined,
    });
    renderWithProviders(
      <PageDetails pageId="11111111-1111-4111-8111-111111111111" />,
      {
        rpc: { pages: fake.pages },
      },
    );

    expect(await screen.findByText("Pages unavailable")).toBeInTheDocument();
    expect(await screen.findByText("Replaces")).toBeInTheDocument();
    const reads = () =>
      fake.listCalls.filter((call) => call.destination !== undefined).length;
    const before = reads();
    await userEvent.click(screen.getByRole("button", { name: "Try again" }));
    await waitFor(() => expect(reads()).toBeGreaterThan(before));
  });

  it("class_link_read_failure_retries", async () => {
    const fake = typedPageRpc({
      pages: [customer, order],
      failList: (call) => call.pageType === "CLASS",
    });
    renderWithProviders(
      <PageDetails pageId="11111111-1111-4111-8111-111111111111" />,
      {
        rpc: { pages: fake.pages },
      },
    );

    expect(await screen.findByText("Pages unavailable")).toBeInTheDocument();
    const classReads = () =>
      fake.listCalls.filter((call) => call.pageType === "CLASS").length;
    const before = classReads();
    await userEvent.click(screen.getByRole("button", { name: "Try again" }));
    await waitFor(() => expect(classReads()).toBeGreaterThan(before));
  });

  it("property_name_opens_preview_and_closes", async () => {
    const fake = typedPageRpc({
      pages: [customer, propertyOf("email", "Email")],
    });
    renderWithProviders(
      <PageDetails pageId="11111111-1111-4111-8111-111111111111" />,
      {
        rpc: { pages: fake.pages },
      },
    );

    await userEvent.click(await screen.findByRole("button", { name: "Email" }));
    const dialog = await screen.findByRole("dialog", {
      name: "Preview: Email",
    });
    await userEvent.click(
      within(dialog).getByRole("button", { name: "Close" }),
    );
    await waitFor(() =>
      expect(screen.queryByRole("dialog")).not.toBeInTheDocument(),
    );
  });
});

describe("class page actions and previews", () => {
  it("relationship_row_opens_both_previews", async () => {
    const fake = typedPageRpc({
      pages: [
        customer,
        order,
        {
          id: "77777777-7777-4777-8777-777777777777",
          displayName: "Places order",
          pageType: "RELATIONSHIP",
          origin: "pages/11111111-1111-4111-8111-111111111111",
          destination: "pages/33333333-3333-4333-8333-333333333333",
        },
      ],
    });
    renderWithProviders(
      <PageDetails pageId="11111111-1111-4111-8111-111111111111" />,
      {
        rpc: { pages: fake.pages },
      },
    );

    await userEvent.click(
      await screen.findByRole("button", { name: "Places order" }),
    );
    expect(
      await screen.findByRole("dialog", { name: "Preview: Places order" }),
    ).toBeInTheDocument();
    await userEvent.keyboard("{Escape}");
    await waitFor(() =>
      expect(screen.queryByRole("dialog")).not.toBeInTheDocument(),
    );

    await userEvent.click(await screen.findByRole("button", { name: "Order" }));
    expect(
      await screen.findByRole("dialog", { name: "Preview: Order" }),
    ).toBeInTheDocument();
  });

  it("optional_add_actions_render_only_when_supplied", async () => {
    const onAddProperty = vi.fn();
    const onAddRelationship = vi.fn();
    const fake = typedPageRpc({ pages: [customer] });
    const { unmount } = renderWithProviders(
      <ClassPageSections
        page={create(PageSchema, {
          ...customer,
          name: "pages/11111111-1111-4111-8111-111111111111",
        })}
        onPreview={() => {}}
      />,
      { rpc: { pages: fake.pages } },
    );
    await waitFor(() =>
      expect(screen.getByText("No properties.")).toBeInTheDocument(),
    );
    expect(
      screen.queryByRole("button", { name: "Add property" }),
    ).not.toBeInTheDocument();
    expect(
      screen.queryByRole("button", { name: "Add relationship" }),
    ).not.toBeInTheDocument();
    unmount();

    renderWithProviders(
      <ClassPageSections
        page={create(PageSchema, {
          ...customer,
          name: "pages/11111111-1111-4111-8111-111111111111",
        })}
        onPreview={() => {}}
        onAddProperty={onAddProperty}
        onAddRelationship={onAddRelationship}
      />,
      { rpc: { pages: fake.pages } },
    );
    await userEvent.click(
      await screen.findByRole("button", { name: "Add property" }),
    );
    await userEvent.click(
      screen.getByRole("button", { name: "Add relationship" }),
    );
    expect(onAddProperty).toHaveBeenCalledOnce();
    expect(onAddRelationship).toHaveBeenCalledOnce();
  });
});

describe("deleting a class", () => {
  it("warns about known references and shows the full refusal with links and a close action", async () => {
    const relationship: FakePage = {
      id: "loop",
      displayName: "Knows",
      pageType: "RELATIONSHIP",
      origin: `pages/${customer.id}`,
      destination: `pages/${customer.id}`,
    };
    const fake = typedPageRpc({
      pages: [customer, propertyOf("email", "Email"), relationship],
    });
    const message = "Page is referenced by 2 pages: Email, Knows";
    renderWithProviders(<PageDetails pageId={customer.id} />, {
      rpc: {
        pages: {
          ...fake.pages,
          deletePage: () => {
            throw new ConnectError(message, Code.FailedPrecondition);
          },
        },
      },
    });
    await screen.findByRole("button", { name: "Email" });
    await screen.findByRole("button", { name: "Knows" });
    const trigger = screen.getByRole("button", { name: "Delete", exact: true });
    await userEvent.click(trigger);
    const dialog = screen.getByRole("dialog");
    expect(
      within(dialog).getByText(
        "1 property and 1 relationship refer to this class. Delete them or move them first.",
      ),
    ).toBeInTheDocument();
    await userEvent.type(
      within(dialog).getByLabelText("Enter Customer to confirm"),
      "Customer",
    );
    expect(
      within(dialog).getByRole("button", { name: "Delete permanently" }),
    ).toBeEnabled();
    await userEvent.click(
      within(dialog).getByRole("button", { name: "Delete permanently" }),
    );
    expect(await within(dialog).findByText(message)).toBeInTheDocument();
    expect(within(dialog).getByRole("alert")).toHaveFocus();
    expect(
      within(dialog).getByText("Nothing was deleted."),
    ).toBeInTheDocument();
    expect(
      within(dialog).queryByLabelText("Enter Customer to confirm"),
    ).not.toBeInTheDocument();
    expect(
      within(dialog).queryByRole("button", { name: "Delete permanently" }),
    ).not.toBeInTheDocument();
    expect(within(dialog).getByRole("link", { name: "Email" })).toHaveAttribute(
      "href",
      "/pages/email",
    );
    expect(within(dialog).getAllByRole("link", { name: "Knows" })).toHaveLength(
      1,
    );
    expect(within(dialog).getByRole("link", { name: "Knows" })).toHaveAttribute(
      "href",
      "/pages/loop",
    );
    await userEvent.click(
      within(dialog).getByRole("button", { name: "Close" }),
    );
    expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
    expect(trigger).toHaveFocus();
  });

  it.each([
    {
      rows: [propertyOf("email", "Email")],
      lastName: "Email",
      warning: "1 property refers to this class. Delete it or move it first.",
    },
    {
      rows: [propertyOf("email", "Email"), propertyOf("phone", "Phone")],
      lastName: "Phone",
      warning:
        "2 properties refer to this class. Delete them or move them first.",
    },
    {
      rows: [
        {
          id: "one",
          displayName: "One",
          pageType: "RELATIONSHIP",
          origin: `pages/${customer.id}`,
          destination: `pages/${order.id}`,
        },
      ],
      lastName: "One",
      warning:
        "1 relationship refers to this class. Delete it or move it first.",
    },
    {
      rows: [
        {
          id: "one",
          displayName: "One",
          pageType: "RELATIONSHIP",
          origin: `pages/${customer.id}`,
          destination: `pages/${order.id}`,
        },
        {
          id: "two",
          displayName: "Two",
          pageType: "RELATIONSHIP",
          origin: `pages/${order.id}`,
          destination: `pages/${customer.id}`,
        },
      ],
      lastName: "Two",
      warning:
        "2 relationships refer to this class. Delete them or move them first.",
    },
  ])(
    "warns with the available reference counts: $warning",
    async ({ rows, lastName, warning }) => {
      const fake = typedPageRpc({ pages: [customer, order, ...rows] });
      renderWithProviders(<PageDetails pageId={customer.id} />, {
        rpc: { pages: fake.pages },
      });
      await screen.findByRole("button", { name: lastName });
      await userEvent.click(
        screen.getByRole("button", { name: "Delete", exact: true }),
      );
      expect(
        within(screen.getByRole("dialog")).getByText(warning),
      ).toBeInTheDocument();
    },
  );

  it("does not present known references for a different kind of refusal", async () => {
    const fake = typedPageRpc({
      pages: [customer, propertyOf("email", "Email")],
    });
    renderWithProviders(<PageDetails pageId={customer.id} />, {
      rpc: {
        pages: {
          ...fake.pages,
          deletePage: () => {
            throw new ConnectError("Not permitted", Code.PermissionDenied);
          },
        },
      },
    });
    await screen.findByRole("button", { name: "Email" });
    await userEvent.click(
      screen.getByRole("button", { name: "Delete", exact: true }),
    );
    const dialog = screen.getByRole("dialog");
    await userEvent.type(
      within(dialog).getByLabelText("Enter Customer to confirm"),
      "Customer",
    );
    await userEvent.click(
      within(dialog).getByRole("button", { name: "Delete permanently" }),
    );
    expect(
      await within(dialog).findByText("Not permitted"),
    ).toBeInTheDocument();
    expect(
      within(dialog).queryByRole("link", { name: "Email" }),
    ).not.toBeInTheDocument();
    expect(
      within(dialog).queryByText(/Known referencing pages/),
    ).not.toBeInTheDocument();
  });

  it("keeps an unreferenced class confirmation free of reference warnings and deletes it", async () => {
    const fake = typedPageRpc({ pages: [customer] });
    const remove = vi.fn(() => ({}));
    renderWithProviders(<PageDetails pageId={customer.id} />, {
      rpc: { pages: { ...fake.pages, deletePage: remove } },
    });
    await screen.findByText("No properties.");
    await userEvent.click(
      screen.getByRole("button", { name: "Delete", exact: true }),
    );
    const dialog = screen.getByRole("dialog");
    expect(
      within(dialog).queryByText(/refer to this class/),
    ).not.toBeInTheDocument();
    await userEvent.type(
      within(dialog).getByLabelText("Enter Customer to confirm"),
      "Customer",
    );
    await userEvent.click(
      within(dialog).getByRole("button", { name: "Delete permanently" }),
    );
    await waitFor(() => expect(remove).toHaveBeenCalledOnce());
    await waitFor(() =>
      expect(screen.queryByRole("dialog")).not.toBeInTheDocument(),
    );
  });

  it("uses a readable fallback for a precondition refusal with no message", async () => {
    const fake = typedPageRpc({ pages: [customer] });
    renderWithProviders(<PageDetails pageId={customer.id} />, {
      rpc: {
        pages: {
          ...fake.pages,
          deletePage: () => {
            throw new ConnectError("", Code.FailedPrecondition);
          },
        },
      },
    });
    await screen.findByText("No properties.");
    await userEvent.click(
      screen.getByRole("button", { name: "Delete", exact: true }),
    );
    const dialog = screen.getByRole("dialog");
    await userEvent.type(
      within(dialog).getByLabelText("Enter Customer to confirm"),
      "Customer",
    );
    await userEvent.click(
      within(dialog).getByRole("button", { name: "Delete permanently" }),
    );
    expect(
      await within(dialog).findByText("An unexpected error occurred."),
    ).toBeInTheDocument();
    expect(
      within(dialog).queryByText("[failed_precondition]"),
    ).not.toBeInTheDocument();
  });

  it.each([
    [Code.FailedPrecondition, "Page is referenced by 2 pages"],
    [Code.PermissionDenied, "A policy prevents this deletion"],
  ])(
    "shows the complete server message even with no known references (%s)",
    async (code, message) => {
      const fake = typedPageRpc({ pages: [customer] });
      renderWithProviders(<PageDetails pageId={customer.id} />, {
        rpc: {
          pages: {
            ...fake.pages,
            deletePage: () => {
              throw new ConnectError(message, code);
            },
          },
        },
      });
      await screen.findByText("No properties.");
      await userEvent.click(
        screen.getByRole("button", { name: "Delete", exact: true }),
      );
      const dialog = screen.getByRole("dialog");
      await userEvent.type(
        within(dialog).getByLabelText("Enter Customer to confirm"),
        "Customer",
      );
      await userEvent.click(
        within(dialog).getByRole("button", { name: "Delete permanently" }),
      );
      expect(await within(dialog).findByText(message)).toBeInTheDocument();
      expect(
        within(dialog).getByText("Nothing was deleted."),
      ).toBeInTheDocument();
      expect(within(dialog).queryByRole("link")).not.toBeInTheDocument();
      await userEvent.click(
        within(dialog).getByRole("button", { name: "Close" }),
      );
      expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
    },
  );
});

const placesOrder: FakePage = {
  id: "77777777-7777-4777-8777-777777777777",
  displayName: "Places order",
  pageType: "RELATIONSHIP",
  origin: "pages/11111111-1111-4111-8111-111111111111",
  destination: "pages/33333333-3333-4333-8333-333333333333",
  cardinality: "MANY_TO_ONE",
};
const fieldOf = (label: string) =>
  screen.getByText(label, { selector: "dt" }).nextElementSibling as HTMLElement;
const fieldAsync = async (label: string) =>
  (await screen.findByText(label, { selector: "dt" }))
    .nextElementSibling as HTMLElement;
const axiomsOf = () => document.querySelector("details pre") as HTMLElement;

describe("property details", () => {
  it.each([
    ["STRING", "String"],
    ["INT", "Int"],
    ["DECIMAL", "Decimal"],
    ["FLOAT", "Float"],
    ["BOOLEAN", "Boolean"],
    ["DATE", "Date"],
    ["DATETIME", "DateTime"],
    ["URI", "URI"],
  ])("datatype_%s_is_labelled_%s", async (value, label) => {
    const fake = typedPageRpc({
      pages: [customer, propertyOf("email", "Email", { datatype: value })],
    });
    renderWithProviders(<PageDetails pageId="email" />, {
      rpc: { pages: fake.pages },
    });
    await waitFor(() =>
      expect(fieldOf("Datatype")).toHaveTextContent(new RegExp(`^${label}$`)),
    );
  });

  it("unknown_datatype_keeps_its_raw_value", async () => {
    const fake = typedPageRpc({
      pages: [customer, propertyOf("shape", "Shape", { datatype: "GEOMETRY" })],
    });
    renderWithProviders(<PageDetails pageId="shape" />, {
      rpc: { pages: fake.pages },
    });
    await waitFor(() =>
      expect(fieldOf("Datatype")).toHaveTextContent(/^GEOMETRY$/),
    );
  });

  it("applies_to_and_mapping_are_navigable", async () => {
    const fake = typedPageRpc({
      pages: [
        customer,
        propertyOf("email", "Email", {
          dataMapping: {
            assetType: "ASSET_TYPE_UC_TABLE",
            assetId: "main.crm.customers",
          },
          column: "email_address",
        }),
      ],
    });
    renderWithProviders(<PageDetails pageId="email" />, {
      rpc: { pages: fake.pages },
    });
    const appliesTo = await waitFor(() => {
      const cell = fieldOf("Applies to");
      expect(
        within(cell).getByRole("button", { name: "Customer" }),
      ).toBeVisible();
      return cell;
    });
    expect(
      within(appliesTo).getByRole("link", { name: "Full page" }),
    ).toHaveAttribute("href", "/pages/11111111-1111-4111-8111-111111111111");
    expect(
      within(fieldOf("Data mapping")).getByRole("link", {
        name: "main.crm.customers",
      }),
    ).toHaveAttribute("href", "/catalog/main/crm/table/customers");
    expect(fieldOf("Column mapping")).toHaveTextContent(/^email_address$/);

    await userEvent.click(
      within(appliesTo).getByRole("button", { name: "Customer" }),
    );
    expect(
      await screen.findByRole("dialog", { name: "Preview: Customer" }),
    ).toBeInTheDocument();
  });

  it("absent_datatype_and_applies_to_show_a_dash", async () => {
    const fake = typedPageRpc({
      pages: [
        customer,
        propertyOf("bare", "Bare", {
          datatype: undefined,
          appliesTo: undefined,
        }),
      ],
    });
    renderWithProviders(<PageDetails pageId="bare" />, {
      rpc: { pages: fake.pages },
    });
    await waitFor(() => expect(fieldOf("Datatype")).toHaveTextContent(/^—$/));
    expect(fieldOf("Applies to")).toHaveTextContent(/^—$/);
    expect(fieldOf("Data mapping")).toHaveTextContent(/^—$/);
  });

  it("applies_to_unreadable_class_is_generic", async () => {
    const fake = typedPageRpc({
      pages: [
        propertyOf("email", "Email", { appliesTo: "pages/hidden-class" }),
      ],
      forbidden: ["hidden-class"],
    });
    renderWithProviders(<PageDetails pageId="email" />, {
      rpc: { pages: fake.pages },
    });
    await waitFor(() =>
      expect(fieldOf("Applies to")).toHaveTextContent(/^Unavailable class$/),
    );
  });

  it("cached_visible_reference_followed_by_denied_refetch_does_not_leak_label", async () => {
    const forbidden: string[] = [];
    const fake = typedPageRpc({
      pages: [customer, propertyOf("email", "Email")],
      forbidden,
    });
    const client = makeQueryClient();
    renderWithProviders(<PageDetails pageId="email" />, {
      rpc: { pages: fake.pages },
      client,
    });
    expect(
      await within(await fieldAsync("Applies to")).findByRole("button", {
        name: "Customer",
      }),
    ).toBeInTheDocument();

    forbidden.push("11111111-1111-4111-8111-111111111111");
    await client.invalidateQueries();
    await waitFor(() =>
      expect(fieldOf("Applies to")).toHaveTextContent(/^Unavailable class$/),
    );
    expect(
      within(fieldOf("Applies to")).queryByRole("button", { name: "Customer" }),
    ).toBeNull();
  });

  it("reference_shows_loading_not_the_cached_label_while_refetch_is_in_flight", async () => {
    const forbidden: string[] = [];
    const fake = typedPageRpc({
      pages: [customer, propertyOf("email", "Email")],
      forbidden,
    });
    const getPage = fake.pages.getPage!;
    let holding = false;
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const client = makeQueryClient();
    renderWithProviders(<PageDetails pageId="email" />, {
      rpc: {
        pages: {
          ...fake.pages,
          getPage: async (request, context) => {
            if (holding) await gate;
            return getPage!(request, context);
          },
        },
      },
      client,
    });
    expect(
      await within(await fieldAsync("Applies to")).findByRole("button", {
        name: "Customer",
      }),
    ).toBeInTheDocument();

    holding = true;
    forbidden.push("11111111-1111-4111-8111-111111111111");
    void client.invalidateQueries();
    await waitFor(() =>
      expect(
        within(fieldOf("Applies to")).getByText("Loading…"),
      ).toBeInTheDocument(),
    );
    expect(
      within(fieldOf("Applies to")).queryByRole("button", { name: "Customer" }),
    ).toBeNull();
    release();
    await waitFor(() =>
      expect(fieldOf("Applies to")).toHaveTextContent(/^Unavailable class$/),
    );
  });
});

describe("relationship details", () => {
  it.each([
    ["MANY_TO_ONE", "Many to one"],
    ["ONE_TO_ONE", "One to one"],
    ["ONE_TO_MANY", "One to many"],
    ["MANY_TO_MANY", "Many to many"],
  ])("cardinality_%s_is_labelled_%s", async (value, label) => {
    const fake = typedPageRpc({
      pages: [customer, order, { ...placesOrder, cardinality: value }],
    });
    renderWithProviders(
      <PageDetails pageId="77777777-7777-4777-8777-777777777777" />,
      {
        rpc: { pages: fake.pages },
      },
    );
    await waitFor(() =>
      expect(fieldOf("Cardinality")).toHaveTextContent(
        new RegExp(`^${label}$`),
      ),
    );
  });

  it("unknown_cardinality_keeps_its_raw_value", async () => {
    const fake = typedPageRpc({
      pages: [
        customer,
        order,
        { ...placesOrder, cardinality: "MANY_TO_NOTHING" },
      ],
    });
    renderWithProviders(
      <PageDetails pageId="77777777-7777-4777-8777-777777777777" />,
      {
        rpc: { pages: fake.pages },
      },
    );
    await waitFor(() =>
      expect(fieldOf("Cardinality")).toHaveTextContent(/^MANY_TO_NOTHING$/),
    );
  });

  it("absent_cardinality_and_axioms_show_a_dash", async () => {
    const fake = typedPageRpc({
      pages: [customer, order, { ...placesOrder, cardinality: undefined }],
    });
    renderWithProviders(
      <PageDetails pageId="77777777-7777-4777-8777-777777777777" />,
      {
        rpc: { pages: fake.pages },
      },
    );
    await waitFor(() =>
      expect(fieldOf("Cardinality")).toHaveTextContent(/^—$/),
    );
    const axioms = await screen.findByText("Axioms");
    expect(axioms.closest("section")).toHaveTextContent("—");
    expect(axioms.closest("section")?.querySelector("details")).toBeNull();
  });

  it("origin_and_destination_open_previews", async () => {
    const fake = typedPageRpc({
      pages: [customer, order, placesOrder],
    });
    renderWithProviders(
      <PageDetails pageId="77777777-7777-4777-8777-777777777777" />,
      {
        rpc: { pages: fake.pages },
      },
    );
    await userEvent.click(
      await within(await fieldAsync("Origin")).findByRole("button", {
        name: "Customer",
      }),
    );
    expect(
      await screen.findByRole("dialog", { name: "Preview: Customer" }),
    ).toBeInTheDocument();
    await userEvent.keyboard("{Escape}");
    await waitFor(() =>
      expect(screen.queryByRole("dialog")).not.toBeInTheDocument(),
    );

    await userEvent.click(
      within(fieldOf("Destination")).getByRole("button", { name: "Order" }),
    );
    expect(
      await screen.findByRole("dialog", { name: "Preview: Order" }),
    ).toBeInTheDocument();
  });

  it("axioms_render_as_inert_open_text", async () => {
    const markup = "<script>window.axiomRan = true</script>";
    const fake = typedPageRpc({
      pages: [customer, order, { ...placesOrder, axioms: markup }],
    });
    renderWithProviders(
      <PageDetails pageId="77777777-7777-4777-8777-777777777777" />,
      {
        rpc: { pages: fake.pages },
      },
    );
    await waitFor(() => expect(axiomsOf()).toHaveTextContent(/^<script>/));
    expect(axiomsOf().textContent).toBe(markup);
    expect(axiomsOf().querySelector("script")).toBeNull();
    expect(
      (window as unknown as { axiomRan?: boolean }).axiomRan,
    ).toBeUndefined();
    expect(screen.getByText("Axioms").closest("details")).toHaveAttribute(
      "open",
    );
  });

  it("long_axioms_stay_in_a_scroll_container", async () => {
    const axioms = "x ".repeat(32768);
    const fake = typedPageRpc({
      pages: [customer, order, { ...placesOrder, axioms }],
    });
    renderWithProviders(
      <PageDetails pageId="77777777-7777-4777-8777-777777777777" />,
      {
        rpc: { pages: fake.pages },
      },
    );
    await waitFor(() => expect(axiomsOf().textContent).toBe(axioms));
    expect(axiomsOf().className).toEqual(
      expect.stringMatching(
        /max-h-\S+.*overflow-auto|overflow-auto.*max-h-\S+/,
      ),
    );
    expect(axiomsOf().className).toContain("whitespace-pre-wrap");
  });

  it("relationship_category_rows_show_direction", async () => {
    const fake = typedPageRpc({
      pages: [
        placesOrder,
        {
          id: "88888888-8888-4888-8888-888888888888",
          displayName: "Buys from",
          pageType: "RELATIONSHIP",
          origin: "pages/44444444-4444-4444-8444-444444444444",
          destination: "pages/11111111-1111-4111-8111-111111111111",
        },
        {
          id: "99999999-9999-4999-8999-999999999999",
          displayName: "Same as",
          pageType: "RELATIONSHIP",
          origin: "pages/11111111-1111-4111-8111-111111111111",
          destination: "pages/11111111-1111-4111-8111-111111111111",
        },
      ],
      links: [
        {
          pageId: "77777777-7777-4777-8777-777777777777",
          category: "CHILD_RELATIONSHIP_OF",
          assetType: "ASSET_TYPE_ACCOUNT_PAGE",
          assetId: "pages/88888888-8888-4888-8888-888888888888",
        },
        {
          pageId: "99999999-9999-4999-8999-999999999999",
          category: "EQUIVALENT_RELATIONSHIP",
          assetType: "ASSET_TYPE_ACCOUNT_PAGE",
          assetId: "77777777-7777-4777-8777-777777777777",
        },
      ],
    });
    renderWithProviders(
      <PageDetails pageId="77777777-7777-4777-8777-777777777777" />,
      {
        rpc: { pages: fake.pages },
      },
    );
    const rowOfLabel = (label: string) =>
      within(screen.getByText(label).closest("tr") as HTMLElement).getAllByRole(
        "cell",
      );
    await waitFor(() => {
      expect(rowOfLabel("Child relationship of")[1]).toHaveTextContent(
        /^Buys from$/,
      );
      expect(rowOfLabel("Child relationship of")[2]).toHaveTextContent(
        /^Places order → Buys from$/,
      );
    });
    expect(rowOfLabel("Equivalent relationship")[1]).toHaveTextContent(
      /^Same as$/,
    );
    expect(rowOfLabel("Equivalent relationship")[2]).toHaveTextContent(
      /^Same as → Places order$/,
    );
  });
});

describe("unknown page types", () => {
  it("unknown_type_shows_common_details_and_a_notice", async () => {
    const fake = typedPageRpc({
      pages: [
        customer,
        { id: "widget", displayName: "Widget", pageType: "WIDGET" },
      ],
    });
    renderWithProviders(<PageDetails pageId="widget" />, {
      rpc: { pages: fake.pages },
    });
    await waitFor(() => expect(fieldOf("Type")).toHaveTextContent(/^WIDGET$/));
    expect(fieldOf("Domain")).toBeInTheDocument();
    expect(
      screen.getByText("This version cannot edit the model of this page type."),
    ).toBeInTheDocument();
    expect(screen.queryByText("Datatype")).not.toBeInTheDocument();
  });
});

describe("typed detail regressions", () => {
  it("failed_direction_keeps_loaded_relationship_rows", async () => {
    const fake = typedPageRpc({
      pages: [customer, order, placesOrder],
      failList: (call) => call.destination !== undefined,
    });
    renderWithProviders(
      <PageDetails pageId="11111111-1111-4111-8111-111111111111" />,
      {
        rpc: { pages: fake.pages },
      },
    );

    expect(
      await screen.findByRole("button", { name: "Places order" }),
    ).toBeInTheDocument();
    expect(await screen.findByText("Pages unavailable")).toBeInTheDocument();
    const reads = (field: "origin" | "destination") =>
      fake.listCalls.filter((call) => call[field] !== undefined).length;
    const originBefore = reads("origin");
    const destinationBefore = reads("destination");
    await userEvent.click(screen.getByRole("button", { name: "Try again" }));
    await waitFor(() =>
      expect(reads("destination")).toBeGreaterThan(destinationBefore),
    );
    expect(reads("origin")).toBe(originBefore);
  });

  it("failed_origin_keeps_loaded_destination_rows_and_retries_origin", async () => {
    const fake = typedPageRpc({
      pages: [customer, order, placesOrder],
      failList: (call) => call.origin !== undefined,
    });
    renderWithProviders(
      <PageDetails pageId="33333333-3333-4333-8333-333333333333" />,
      {
        rpc: { pages: fake.pages },
      },
    );

    expect(await screen.findByText("Pages unavailable")).toBeInTheDocument();
    expect(
      await screen.findByRole("button", { name: "Places order" }),
    ).toBeInTheDocument();
    const reads = (field: "origin" | "destination") =>
      fake.listCalls.filter((call) => call[field] !== undefined).length;
    const originBefore = reads("origin");
    const destinationBefore = reads("destination");
    await userEvent.click(screen.getByRole("button", { name: "Try again" }));
    await waitFor(() => expect(reads("origin")).toBeGreaterThan(originBefore));
    expect(reads("destination")).toBe(destinationBefore);
  });

  it("preview_over_page_keeps_its_own_details_heading", async () => {
    const fake = typedPageRpc({ pages: [customer, order, placesOrder] });
    renderWithProviders(
      <PageDetails pageId="77777777-7777-4777-8777-777777777777" />,
      {
        rpc: { pages: fake.pages },
      },
    );
    await userEvent.click(
      await within(await fieldAsync("Destination")).findByRole("button", {
        name: "Order",
      }),
    );
    const dialog = await screen.findByRole("dialog", {
      name: "Preview: Order",
    });
    const section = await within(dialog).findByRole("region", {
      name: "Details",
    });
    const heading = document.getElementById(
      section.getAttribute("aria-labelledby") ?? "",
    );
    expect(dialog).toContainElement(heading);
  });

  it("preview_replaces_the_previewed_page_without_nesting", async () => {
    const fake = typedPageRpc({
      pages: [customer, propertyOf("email", "Email")],
    });
    renderWithProviders(
      <PageDetails pageId="11111111-1111-4111-8111-111111111111" />,
      {
        rpc: { pages: fake.pages },
      },
    );
    await userEvent.click(await screen.findByRole("button", { name: "Email" }));
    const first = await screen.findByRole("dialog", { name: "Preview: Email" });
    await userEvent.click(
      await within(first).findByRole("button", { name: "Customer" }),
    );
    expect(
      await screen.findByRole("dialog", { name: "Preview: Customer" }),
    ).toBeInTheDocument();
    expect(screen.getAllByRole("dialog")).toHaveLength(1);

    await userEvent.keyboard("{Escape}");
    await waitFor(() =>
      expect(screen.getByRole("button", { name: "Email" })).toHaveFocus(),
    );
  });
});

describe("class reference focus", () => {
  it("keeps one focusable reference when the class becomes unavailable", async () => {
    const forbidden: string[] = [];
    const fake = typedPageRpc({
      pages: [customer, propertyOf("email", "Email")],
      forbidden,
    });
    const client = makeQueryClient();
    renderWithProviders(<PageDetails pageId="email" />, {
      rpc: { pages: fake.pages },
      client,
    });
    const reference = await within(await fieldAsync("Applies to")).findByRole(
      "button",
      { name: "Customer" },
    );
    reference.focus();

    forbidden.push("11111111-1111-4111-8111-111111111111");
    void client.invalidateQueries();
    await waitFor(() =>
      expect(fieldOf("Applies to")).toHaveTextContent(/^Unavailable class$/),
    );
    expect(
      within(fieldOf("Applies to")).getByRole("button", {
        name: "Unavailable class",
      }),
    ).toBe(reference);
    expect(reference).toHaveFocus();
    expect(within(fieldOf("Applies to")).queryByRole("link")).toBeNull();
  });
});
