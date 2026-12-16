import { useState } from "react";
import { describe, expect, it, vi } from "vitest";
import { act, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { makeQueryClient, renderWithProviders } from "@/test/providers";
import { typedPageRpc, type FakePage } from "@/test/typedPageFakes";

vi.mock("@tanstack/react-router", () => import("@/test/tanstack-router-mock"));

import PagePreviewPanel from "@/components/PagePreviewPanel";
import PageDetails from "@/pages/PageDetails";

const customer: FakePage = {
  id: "customer-a",
  displayName: "Customer",
  pageType: "CLASS",
  description: "A buyer of goods.",
  body: "Customer body.",
  synonyms: ["Buyer", "Account"],
};

// Harness opens the preview from a trigger, the way a page does.
function Harness({ target }: { target: string }) {
  const [pageId, setPageId] = useState<string>();
  return (
    <>
      <button type="button" onClick={() => setPageId(target)}>
        Open preview
      </button>
      <PagePreviewPanel
        pageId={pageId}
        onPreview={setPageId}
        onClose={() => setPageId(undefined)}
      />
    </>
  );
}

describe("page preview", () => {
  it("preview_focus_traps_and_restores_focus", async () => {
    const fake = typedPageRpc({ pages: [customer] });
    renderWithProviders(<Harness target="customer-a" />, {
      rpc: { pages: fake.pages },
    });
    const trigger = screen.getByRole("button", { name: "Open preview" });
    trigger.focus();
    await userEvent.keyboard("{Enter}");
    const dialog = await screen.findByRole("dialog", {
      name: "Preview: Customer",
    });

    for (let i = 0; i < 10; i++) {
      await userEvent.tab();
      expect(dialog).toContainElement(document.activeElement as HTMLElement);
    }
    await userEvent.keyboard("{Escape}");
    await waitFor(() =>
      expect(screen.queryByRole("dialog")).not.toBeInTheDocument(),
    );
    await waitFor(() => expect(trigger).toHaveFocus());
  });

  it("preview_escape_and_close_dismiss", async () => {
    const fake = typedPageRpc({ pages: [customer] });
    renderWithProviders(<Harness target="customer-a" />, {
      rpc: { pages: fake.pages },
    });
    await userEvent.click(screen.getByRole("button", { name: "Open preview" }));
    const dialog = await screen.findByRole("dialog", {
      name: "Preview: Customer",
    });
    await userEvent.click(
      within(dialog).getByRole("button", { name: "Close" }),
    );
    await waitFor(() =>
      expect(screen.queryByRole("dialog")).not.toBeInTheDocument(),
    );

    await userEvent.click(screen.getByRole("button", { name: "Open preview" }));
    await screen.findByRole("dialog", { name: "Preview: Customer" });
    await userEvent.keyboard("{Escape}");
    await waitFor(() =>
      expect(screen.queryByRole("dialog")).not.toBeInTheDocument(),
    );
  });

  it.each([
    [
      "missing-page",
      "This page is unavailable or you do not have access to it.",
      false,
    ],
    [
      "secret-page",
      "This page is unavailable or you do not have access to it.",
      false,
    ],
    ["flaky-page", "Could not load this page.", true],
  ])(
    "preview_unknown_reference_is_generic (%s)",
    async (target, message, retryable) => {
      const fake = typedPageRpc({
        pages: [customer],
        forbidden: ["secret-page"],
        unavailable: ["flaky-page"],
      });
      renderWithProviders(<Harness target={target} />, {
        rpc: { pages: fake.pages },
      });
      await userEvent.click(
        screen.getByRole("button", { name: "Open preview" }),
      );
      const dialog = await screen.findByRole("dialog", {
        name: "Page preview",
      });
      expect(await within(dialog).findByRole("alert")).toHaveTextContent(
        message,
      );
      expect(
        within(dialog).queryByRole("button", { name: "Try again" }) !== null,
      ).toBe(retryable);
    },
  );

  it("preview_renders_without_nested_class_sections", async () => {
    const fake = typedPageRpc({ pages: [customer] });
    renderWithProviders(<Harness target="customer-a" />, {
      rpc: { pages: fake.pages },
    });
    await userEvent.click(screen.getByRole("button", { name: "Open preview" }));
    const dialog = await screen.findByRole("dialog", {
      name: "Preview: Customer",
    });
    expect(
      await within(dialog).findByText("Customer body.", { selector: "pre" }),
    ).toBeInTheDocument();
    expect(within(dialog).getByText("A buyer of goods.")).toBeInTheDocument();
    expect(
      within(dialog).getByRole("heading", { name: "Synonyms" }),
    ).toBeInTheDocument();
    expect(within(dialog).getByText("Buyer, Account")).toBeInTheDocument();
    expect(
      within(dialog)
        .getAllByRole("heading")
        .map((heading) => [
          heading.textContent,
          heading.getAttribute("aria-level") ?? heading.tagName.toLowerCase(),
        ]),
    ).toEqual([
      ["Preview: Customer", "h2"],
      ["Description", "2"],
      ["Body", "h2"],
      ["Details", "h2"],
      ["Synonyms", "h2"],
    ]);
    expect(
      within(dialog).queryByRole("heading", { name: "Properties" }),
    ).not.toBeInTheDocument();
    expect(
      within(dialog).queryByRole("heading", { name: "Relationships" }),
    ).not.toBeInTheDocument();
  });

  it("packs preview sections at the top of the scrollable panel", async () => {
    const fake = typedPageRpc({ pages: [customer] });
    renderWithProviders(<Harness target="customer-a" />, {
      rpc: { pages: fake.pages },
    });
    await userEvent.click(screen.getByRole("button", { name: "Open preview" }));
    const dialog = await screen.findByRole("dialog", {
      name: "Preview: Customer",
    });
    const body = within(dialog).getByRole("heading", { name: "Body" });
    expect(body.closest("section")?.parentElement).toBe(dialog);
    expect(dialog).toHaveClass(
      "grid",
      "content-start",
      "gap-4",
      "overflow-y-auto",
    );
  });

  it("matches the full page section order", async () => {
    const fake = typedPageRpc({ pages: [customer] });
    const { container } = renderWithProviders(
      <>
        <PageDetails pageId="customer-a" />
        <Harness target="customer-a" />
      </>,
      { rpc: { pages: fake.pages } },
    );
    await screen.findByText("Customer body.", { selector: "pre" });
    const sectionNames = ["Description", "Body", "Details", "Synonyms"];
    const sectionOrder = (root: HTMLElement) =>
      within(root)
        .getAllByRole("heading")
        .map((heading) => heading.textContent)
        .filter((name) => sectionNames.includes(name ?? ""));
    const fullPageOrder = sectionOrder(container);
    expect(fullPageOrder).toEqual(sectionNames);

    await userEvent.click(screen.getByRole("button", { name: "Open preview" }));
    const dialog = await screen.findByRole("dialog", {
      name: "Preview: Customer",
    });
    expect(sectionOrder(dialog)).toEqual(fullPageOrder);
  });

  it("preview_contents_stay_within_panel_and_wrap_long_values", async () => {
    const knownAsset = "acme_enterprise.sales.order_margin_cents";
    const inventedAsset = `${"c".repeat(35)}.${"s".repeat(35)}.${"a".repeat(48)}`;
    const longValue = "long_" + "x".repeat(120);
    const originName = "origin_" + "o".repeat(90);
    const destinationName = "destination_" + "d".repeat(90);
    const propertyName = "property_" + "p".repeat(90);
    const relationshipName = "relationship_" + "r".repeat(90);
    const domainName = "domain_" + "n".repeat(90);
    const fake = typedPageRpc({
      pages: [
        {
          ...customer,
          id: "order",
          displayName: "Order",
          synonyms: [longValue],
        },
        {
          id: "long-property",
          displayName: propertyName,
          pageType: "PROPERTY",
          domain: `domains/${domainName}`,
          datatype: "STRING",
          appliesTo: "pages/long-origin",
          dataMapping: {
            assetType: "ASSET_TYPE_UC_TABLE",
            assetId: knownAsset,
          },
          column: longValue,
          synonyms: [longValue],
        },
        {
          id: "long-relationship",
          displayName: relationshipName,
          pageType: "RELATIONSHIP",
          origin: "pages/long-origin",
          destination: "pages/long-destination",
          axioms: longValue,
        },
        {
          ...customer,
          id: "long-origin",
          displayName: originName,
        },
        {
          ...customer,
          id: "long-destination",
          displayName: destinationName,
        },
      ],
      links: [
        {
          pageId: "order",
          category: "DATA_MAPPING",
          assetType: "ASSET_TYPE_UC_TABLE",
          assetId: knownAsset,
        },
        {
          pageId: "order",
          category: "DATA_MAPPING",
          assetType: "ASSET_TYPE_UC_TABLE",
          assetId: inventedAsset,
        },
      ],
    });
    const renderPreview = (target: string) =>
      renderWithProviders(<Harness target={target} />, {
        rpc: { pages: fake.pages },
      });
    const expectNoWrappingConflict = (root: HTMLElement) => {
      const conflictingElements = [
        ...root.querySelectorAll<HTMLElement>("[class]"),
      ].filter(
        (element) =>
          element.classList.contains("break-words") &&
          element.classList.contains("[overflow-wrap:anywhere]"),
      );
      expect(conflictingElements).toEqual([]);
    };

    const classPreview = renderPreview("order");
    await userEvent.click(screen.getByRole("button", { name: "Open preview" }));
    const classDialog = await screen.findByRole("dialog", {
      name: "Preview: Order",
    });
    expect(classDialog).toHaveClass("min-w-0", "max-w-md");
    expect(classDialog).toHaveClass("[&>*]:min-w-0", "[&>*]:max-w-full");
    const detailsGrid = classDialog.querySelector("dl");
    expect(detailsGrid).toHaveClass("min-w-0", "max-w-full");
    expect(detailsGrid).toHaveClass(
      "grid-cols-[8rem_minmax(0,1fr)]",
      "[&>dd]:min-w-0",
      "[&>dd]:max-w-full",
      "[&>dd]:[overflow-wrap:anywhere]",
    );
    expect(detailsGrid).not.toHaveClass("[&>dd]:break-words");
    expectNoWrappingConflict(classDialog);
    const description = within(classDialog).getByText("A buyer of goods.");
    expect(description).toHaveClass("[overflow-wrap:anywhere]");
    expect(description).not.toHaveClass("break-words");
    for (const name of [knownAsset, inventedAsset]) {
      const link = within(classDialog).getByRole("link", { name });
      expect(link).toHaveTextContent(name);
      expect(link.querySelectorAll("wbr")).toHaveLength(
        name.match(/[._]/g)?.length ?? 0,
      );
    }
    classPreview.unmount();

    const propertyPreview = renderPreview("long-property");
    await userEvent.click(screen.getByRole("button", { name: "Open preview" }));
    const propertyDialog = await screen.findByRole("dialog", {
      name: `Preview: ${propertyName}`,
    });
    const title = within(propertyDialog).getByRole("heading", {
      name: `Preview: ${propertyName}`,
    });
    expect(title).toHaveClass("[overflow-wrap:anywhere]", "leading-normal");
    expect(title.parentElement).toHaveClass("min-w-0", "max-w-full", "pr-8");
    expect(title).not.toHaveClass("break-words");
    const domainLink = within(propertyDialog).getByRole("link", {
      name: domainName,
    });
    expect(domainLink).toHaveClass("[overflow-wrap:anywhere]");
    expect(domainLink).not.toHaveClass("break-words");
    const appliesTo = within(propertyDialog).getByRole("button", {
      name: originName,
    });
    expect(appliesTo).toHaveClass("[overflow-wrap:anywhere]");
    expect(appliesTo).not.toHaveClass("break-words");
    expect(
      within(propertyDialog).getByText(longValue, { selector: "dd" }),
    ).toBeInTheDocument();
    const synonyms = within(propertyDialog).getByText(longValue, {
      selector: "p",
    });
    expect(synonyms).toHaveClass("[overflow-wrap:anywhere]");
    expect(synonyms).not.toHaveClass("break-words");
    expectNoWrappingConflict(propertyDialog);
    propertyPreview.unmount();

    renderPreview("long-relationship");
    await userEvent.click(screen.getByRole("button", { name: "Open preview" }));
    const relationshipDialog = await screen.findByRole("dialog", {
      name: `Preview: ${relationshipName}`,
    });
    const origin = within(relationshipDialog).getByRole("button", {
      name: originName,
    });
    expect(origin).toHaveClass("[overflow-wrap:anywhere]");
    expect(origin).not.toHaveClass("break-words");
    const destination = within(relationshipDialog).getByRole("button", {
      name: destinationName,
    });
    expect(destination).toHaveClass("[overflow-wrap:anywhere]");
    expect(destination).not.toHaveClass("break-words");
    expect(
      within(relationshipDialog).getByText(longValue, { selector: "pre" }),
    ).toHaveClass("max-w-full", "overflow-auto", "[overflow-wrap:anywhere]");
    expectNoWrappingConflict(relationshipDialog);
  });

  it("preview_leaves_unmapped_table_column_as_a_plain_dash", async () => {
    const fake = typedPageRpc({
      pages: [
        {
          id: "table-property",
          displayName: "Table property",
          pageType: "PROPERTY",
          datatype: "STRING",
          appliesTo: "pages/customer-a",
          dataMapping: {
            assetType: "ASSET_TYPE_UC_TABLE",
            assetId: "main.finance.customers",
          },
        },
        customer,
      ],
    });
    const renderPreview = (target: string) =>
      renderWithProviders(<Harness target={target} />, {
        rpc: { pages: fake.pages },
      });

    renderPreview("table-property");
    await userEvent.click(screen.getByRole("button", { name: "Open preview" }));
    const tableDialog = await screen.findByRole("dialog", {
      name: "Preview: Table property",
    });
    const tableCell = within(tableDialog).getByText("Column mapping", {
      selector: "dt",
    }).nextElementSibling as HTMLElement;
    expect(tableCell).toHaveTextContent(/^—$/);
    expect(tableCell.querySelector('[data-slot="tooltip-trigger"]')).toBeNull();
  });

  it("preview_open_page_links_to_full_page", async () => {
    const fake = typedPageRpc({ pages: [customer] });
    renderWithProviders(<Harness target="customer-a" />, {
      rpc: { pages: fake.pages },
    });
    await userEvent.click(screen.getByRole("button", { name: "Open preview" }));
    const dialog = await screen.findByRole("dialog", {
      name: "Preview: Customer",
    });
    expect(
      await within(dialog).findByRole("link", { name: "Open page" }),
    ).toHaveAttribute("href", "/pages/customer-a");
  });

  it("preview_does_not_execute_stored_html", async () => {
    const markup = '<img src="x" onerror="window.previewRan = true">';
    const fake = typedPageRpc({
      pages: [{ ...customer, body: markup }],
    });
    renderWithProviders(<Harness target="customer-a" />, {
      rpc: { pages: fake.pages },
    });
    await userEvent.click(screen.getByRole("button", { name: "Open preview" }));
    const dialog = await screen.findByRole("dialog", {
      name: "Preview: Customer",
    });
    expect(
      await within(dialog).findByText(markup, { selector: "pre" }),
    ).toBeInTheDocument();
    expect(dialog.querySelector("img")).toBeNull();
    expect(
      (window as unknown as { previewRan?: boolean }).previewRan,
    ).toBeUndefined();
  });

  it("preview_title_drops_name_after_failed_refetch", async () => {
    // The fake reads this array on every call, so a page can turn forbidden
    // after it was read once.
    const forbidden: string[] = [];
    const fake = typedPageRpc({ pages: [customer], forbidden });
    const client = makeQueryClient();
    renderWithProviders(<Harness target="customer-a" />, {
      rpc: { pages: fake.pages },
      client,
    });
    await userEvent.click(screen.getByRole("button", { name: "Open preview" }));
    await screen.findByRole("dialog", { name: "Preview: Customer" });
    await userEvent.keyboard("{Escape}");
    await waitFor(() =>
      expect(screen.queryByRole("dialog")).not.toBeInTheDocument(),
    );

    forbidden.push("customer-a");
    await client.invalidateQueries();
    await userEvent.click(screen.getByRole("button", { name: "Open preview" }));
    const dialog = await screen.findByRole("dialog", { name: "Page preview" });
    expect(await within(dialog).findByRole("alert")).toHaveTextContent(
      "This page is unavailable or you do not have access to it.",
    );
    expect(
      screen.queryByRole("dialog", { name: "Preview: Customer" }),
    ).not.toBeInTheDocument();
  });

  it("reopened_preview_waits_for_refetch_before_showing_cached_page", async () => {
    const forbidden: string[] = [];
    const fake = typedPageRpc({ pages: [customer], forbidden });
    const getPage = fake.pages.getPage!;
    let holding = false;
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const client = makeQueryClient();
    renderWithProviders(<Harness target="customer-a" />, {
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
    await userEvent.click(screen.getByRole("button", { name: "Open preview" }));
    await screen.findByRole("dialog", { name: "Preview: Customer" });
    await userEvent.keyboard("{Escape}");
    await waitFor(() =>
      expect(screen.queryByRole("dialog")).not.toBeInTheDocument(),
    );

    holding = true;
    forbidden.push("customer-a");
    await client.invalidateQueries();
    await userEvent.click(screen.getByRole("button", { name: "Open preview" }));
    const dialog = await screen.findByRole("dialog", { name: "Page preview" });
    expect(within(dialog).queryByText("Customer body.")).toBeNull();
    expect(
      screen.queryByRole("dialog", { name: "Preview: Customer" }),
    ).toBeNull();

    release();
    expect(await within(dialog).findByRole("alert")).toHaveTextContent(
      "This page is unavailable or you do not have access to it.",
    );
  });

  it("preview_focus_returns_to_the_opener_after_replacement", async () => {
    const fake = typedPageRpc({
      pages: [
        customer,
        { id: "order", displayName: "Order", pageType: "CLASS" },
        {
          id: "places-order",
          displayName: "Places order",
          pageType: "RELATIONSHIP",
          origin: "pages/customer-a",
          destination: "pages/order",
        },
      ],
    });
    renderWithProviders(<Harness target="places-order" />, {
      rpc: { pages: fake.pages },
    });
    const trigger = screen.getByRole("button", { name: "Open preview" });
    trigger.focus();
    await userEvent.keyboard("{Enter}");
    const first = await screen.findByRole("dialog", {
      name: "Preview: Places order",
    });
    await userEvent.click(
      await within(first).findByRole("button", { name: "Order" }),
    );
    await screen.findByRole("dialog", { name: "Preview: Order" });
    await userEvent.keyboard("{Escape}");
    await waitFor(() =>
      expect(screen.queryByRole("dialog")).not.toBeInTheDocument(),
    );
    await waitFor(() => expect(trigger).toHaveFocus());
  });

  it("preview_reference_keeps_focus_across_a_refetch", async () => {
    const fake = typedPageRpc({
      pages: [
        customer,
        {
          id: "email",
          displayName: "Email",
          pageType: "PROPERTY",
          domain: "domains/finance",
          datatype: "STRING",
          appliesTo: "pages/customer-a",
        },
      ],
    });
    const getPage = fake.pages.getPage!;
    let holding = false;
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const client = makeQueryClient();
    renderWithProviders(<Harness target="email" />, {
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
    await userEvent.click(screen.getByRole("button", { name: "Open preview" }));
    const dialog = await screen.findByRole("dialog", {
      name: "Preview: Email",
    });
    const reference = await within(dialog).findByRole("button", {
      name: "Customer",
    });
    reference.focus();

    holding = true;
    void client.invalidateQueries();
    await waitFor(() => expect(reference).toHaveTextContent("Loading…"));
    expect(reference).toHaveFocus();
    release();
    await waitFor(() => expect(reference).toHaveTextContent("Customer"));
    expect(reference).toHaveFocus();
    expect(within(dialog).getByRole("button", { name: "Customer" })).toBe(
      reference,
    );
  });

  it("preview_hides_every_cached_value_while_the_refetch_is_pending", async () => {
    const mapped: FakePage = {
      id: "email",
      displayName: "Email",
      pageType: "PROPERTY",
      domain: "domains/sales",
      appliesTo: "pages/customer-a",
      datatype: "DECIMAL",
      ownerIds: ["dana.ops"],
      synonyms: ["Mail address"],
      dataMapping: {
        assetType: "ASSET_TYPE_UC_TABLE",
        assetId: "main.sales.contacts",
      },
      column: "email_address",
    };
    const fake = typedPageRpc({ pages: [customer, mapped] });
    const getPage = fake.pages.getPage!;
    const gate = { holding: false, release: () => {} };
    const wait = new Promise<void>((resolve) => {
      gate.release = resolve;
    });
    const client = makeQueryClient();
    renderWithProviders(<Harness target="email" />, {
      rpc: {
        pages: {
          ...fake.pages,
          getPage: async (request, context) => {
            if (gate.holding && request.pageId === "email") await wait;
            return getPage!(request, context);
          },
        },
      },
      client,
    });
    // Open once so the page is cached, then close.
    await userEvent.click(screen.getByRole("button", { name: "Open preview" }));
    const first = await screen.findByRole("dialog", { name: "Preview: Email" });
    expect(within(first).getByText("dana.ops")).toBeInTheDocument();
    expect(within(first).getByText("Mail address")).toBeInTheDocument();
    expect(within(first).getByText("main.sales.contacts")).toBeInTheDocument();
    await userEvent.keyboard("{Escape}");
    await waitFor(() =>
      expect(screen.queryByRole("dialog")).not.toBeInTheDocument(),
    );

    gate.holding = true;
    void client.invalidateQueries();
    await userEvent.click(screen.getByRole("button", { name: "Open preview" }));
    const dialog = await screen.findByRole("dialog", { name: "Page preview" });
    const reference = await within(dialog).findByRole("button", {
      name: "Loading…",
    });
    reference.focus();
    for (const cached of [
      "dana.ops",
      "Mail address",
      "finance",
      "sales",
      "Decimal",
      "main.sales.contacts",
      "email_address",
      "Customer",
    ]) {
      expect(within(dialog).queryByText(cached)).toBeNull();
    }
    expect(reference).toHaveFocus();

    gate.release();
    await waitFor(() =>
      expect(within(dialog).getByText("dana.ops")).toBeInTheDocument(),
    );
    expect(within(dialog).getByText("Decimal")).toBeInTheDocument();
    expect(reference).toHaveFocus();
    expect(within(dialog).getByRole("button", { name: "Customer" })).toBe(
      reference,
    );
  });

  it("preview_hides_cached_axioms_and_cardinality_while_the_refetch_is_pending", async () => {
    const link: FakePage = {
      id: "places-order",
      displayName: "Places order",
      pageType: "RELATIONSHIP",
      origin: "pages/customer-a",
      destination: "pages/customer-a",
      cardinality: "ONE_TO_MANY",
      axioms: "uc:places uc:order .",
    };
    const fake = typedPageRpc({ pages: [customer, link] });
    const getPage = fake.pages.getPage!;
    const gate = { holding: false, release: () => {} };
    const wait = new Promise<void>((resolve) => {
      gate.release = resolve;
    });
    const client = makeQueryClient();
    renderWithProviders(<Harness target="places-order" />, {
      rpc: {
        pages: {
          ...fake.pages,
          getPage: async (request, context) => {
            if (gate.holding && request.pageId === "places-order") await wait;
            return getPage!(request, context);
          },
        },
      },
      client,
    });
    await userEvent.click(screen.getByRole("button", { name: "Open preview" }));
    const first = await screen.findByRole("dialog", {
      name: "Preview: Places order",
    });
    expect(within(first).getByText("uc:places uc:order .")).toBeInTheDocument();
    expect(
      within(first).getByText("Axioms").closest("details"),
    ).toHaveAttribute("open");
    await userEvent.keyboard("{Escape}");
    await waitFor(() =>
      expect(screen.queryByRole("dialog")).not.toBeInTheDocument(),
    );

    gate.holding = true;
    void client.invalidateQueries();
    await userEvent.click(screen.getByRole("button", { name: "Open preview" }));
    const dialog = await screen.findByRole("dialog", { name: "Page preview" });
    // The details stay mounted while the values wait for the refetch.
    expect(
      within(dialog).getByRole("heading", { name: "Details" }),
    ).toBeInTheDocument();
    expect(
      within(dialog).getByText("Cardinality", { selector: "dt" }),
    ).toBeInTheDocument();
    expect(dialog.querySelector("details pre")).toHaveTextContent("Loading…");
    expect(within(dialog).queryByText("uc:places uc:order .")).toBeNull();
    expect(within(dialog).queryByText("One to many")).toBeNull();
    gate.release();
    await waitFor(() =>
      expect(within(dialog).getByText("One to many")).toBeInTheDocument(),
    );
    expect(
      within(dialog).getByText("uc:places uc:order ."),
    ).toBeInTheDocument();
  });
});

describe("pending preview destinations", () => {
  it("keeps every destination inert and its element mounted while pending", async () => {
    const mapped: FakePage = {
      id: "email",
      displayName: "Email",
      pageType: "PROPERTY",
      domain: "domains/finance",
      appliesTo: "pages/customer-a",
      datatype: "STRING",
      dataMapping: {
        assetType: "ASSET_TYPE_UC_TABLE",
        assetId: "main.sales.contacts",
      },
      column: "email_address",
    };
    const fake = typedPageRpc({ pages: [customer, mapped] });
    const getPage = fake.pages.getPage!;
    const gate = { holding: false, release: () => {} };
    const wait = new Promise<void>((resolve) => {
      gate.release = resolve;
    });
    const client = makeQueryClient();
    renderWithProviders(<Harness target="email" />, {
      rpc: {
        pages: {
          ...fake.pages,
          getPage: async (request, context) => {
            if (gate.holding && request.pageId === "email") await wait;
            return getPage!(request, context);
          },
        },
      },
      client,
    });
    await userEvent.click(screen.getByRole("button", { name: "Open preview" }));
    await screen.findByRole("dialog", { name: "Preview: Email" });
    await userEvent.keyboard("{Escape}");
    await waitFor(() =>
      expect(screen.queryByRole("dialog")).not.toBeInTheDocument(),
    );

    gate.holding = true;
    void client.invalidateQueries();
    await userEvent.click(screen.getByRole("button", { name: "Open preview" }));
    const dialog = await screen.findByRole("dialog", { name: "Page preview" });
    const cellOf = (label: string) =>
      within(dialog).getByText(label, { selector: "dt" })
        .nextElementSibling as HTMLElement;

    const domain = within(cellOf("Domain")).getByRole("link");
    expect(domain).not.toHaveAttribute("href");
    expect(domain).toHaveAttribute("aria-disabled", "true");
    const mapping = within(cellOf("Data mapping")).getByRole("link");
    expect(mapping).toHaveTextContent("Loading…");
    expect(mapping).not.toHaveAttribute("href");
    const fullPage = within(cellOf("Applies to")).getByRole("link", {
      name: "Full page",
    });
    expect(fullPage).not.toHaveAttribute("href");

    gate.release();
    await waitFor(() =>
      expect(within(cellOf("Domain")).getByRole("link")).toHaveAttribute(
        "href",
        "/domains/finance",
      ),
    );
    expect(within(cellOf("Domain")).getByRole("link")).toBe(domain);
    expect(
      within(cellOf("Data mapping")).getByRole("link", {
        name: "main.sales.contacts",
      }),
    ).toBe(mapping);
  });
});
