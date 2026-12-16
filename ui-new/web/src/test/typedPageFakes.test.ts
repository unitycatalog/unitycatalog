import { describe, expect, it } from "vitest";
import { Code, createClient } from "@connectrpc/connect";
import { PageService, PageState } from "@/gen/uc/v1/page_pb";
import { makeTransport } from "@/test/providers";
import { typedPageRpc } from "@/test/typedPageFakes";

const a = "11111111-1111-4111-8111-111111111111";
const b = "22222222-2222-4222-8222-222222222222";
const c = "33333333-3333-4333-8333-333333333333";
const table = "ASSET_TYPE_UC_TABLE";
const page = "ASSET_TYPE_ACCOUNT_PAGE";
const ref = (id: string) => `pages/${id}`;
const classA = {
  id: a,
  displayName: "Alpha",
  pageType: "CLASS",
  description: "Class alpha",
};
const classB = {
  id: b,
  displayName: "Beta",
  pageType: "CLASS",
  description: "Class beta",
};

function setup(options: Parameters<typeof typedPageRpc>[0]) {
  const fake = typedPageRpc(options);
  return createClient(
    PageService,
    makeTransport(undefined, { pages: fake.pages }),
  );
}

describe("typed page fake server contract", () => {
  it("defaults created pages to draft, preserves published, and matches DEFAULT", async () => {
    const client = setup({
      pages: [
        { id: a, displayName: "Default", pageType: "DEFAULT" },
        { id: b, displayName: "Explicit", pageType: "DEFAULT" },
        { id: c, displayName: "Class", pageType: "CLASS" },
      ],
    });
    const defaults = await client.listPages({ pageType: "DEFAULT" });
    expect(defaults.pages.map((p) => p.displayName)).toEqual([
      "Default",
      "Explicit",
    ]);
    expect(defaults.pages.map((p) => p.pageType)).toEqual([
      "DEFAULT",
      "DEFAULT",
    ]);
    const draft = await client.createPage({
      domain: "domains/finance",
      displayName: "Draft",
    });
    const published = await client.createPage({
      domain: "domains/finance",
      displayName: "Published",
      state: PageState.PUBLISHED,
    });
    expect(draft.page?.name).toMatch(
      /^pages\/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/,
    );
    expect(draft.page?.name).not.toBe(published.page?.name);
    expect(draft.page?.state).toBe(PageState.DRAFT);
    expect(published.page?.state).toBe(PageState.PUBLISHED);
    expect(
      (await client.listPages({ state: PageState.DRAFT })).pages.map(
        (p) => p.displayName,
      ),
    ).toContain("Draft");
  });

  it("redacts unreadable mappings, columns, references and pages while retaining descriptions", async () => {
    const client = setup({
      pages: [
        classA,
        classB,
        {
          id: c,
          displayName: "Hidden mapping",
          pageType: "PROPERTY",
          description: "A description",
          appliesTo: ref(b),
          dataMapping: { assetType: table, assetId: "main.sales.orders" },
          column: "amount",
        },
      ],
      forbidden: [b],
      unreadableAssets: ["main.sales.orders"],
    });
    const response = await client.getPage({ pageId: c });
    expect(response.page?.dataMapping).toBeUndefined();
    expect(response.page?.column).toBeUndefined();
    expect(response.page?.appliesTo).toBeUndefined();
    await expect(client.getPage({ pageId: b })).rejects.toMatchObject({
      code: Code.NotFound,
    });
    const list = await client.listPages({ pageType: "PROPERTY" });
    expect(list.pages[0]).toMatchObject({ description: "A description" });
    expect(list.pages[0].dataMapping).toBeUndefined();
    expect(list.pages[0].column).toBeUndefined();
    expect(list.pages[0].appliesTo).toBeUndefined();
    expect((await client.listPages({})).pages.map((p) => p.name)).not.toContain(
      ref(b),
    );
  });

  it("redacts an unreadable mapping even when stored by UUID alias", async () => {
    const client = setup({
      pages: [
        classA,
        {
          id: b,
          displayName: "Property",
          pageType: "PROPERTY",
          appliesTo: ref(a),
          dataMapping: { assetType: table, assetId: c },
          column: "private",
        },
      ],
      assetAliases: { [table]: { [c]: "main.sales.orders" } },
      unreadableAssets: ["main.sales.orders"],
    });
    const result = await client.getPage({ pageId: b });
    expect(result.page?.dataMapping).toBeUndefined();
    expect(result.page?.column).toBeUndefined();
  });

  it("normalizes page links and deduplicates mapping links by resolved type and identity", async () => {
    const client = setup({
      pages: [classA, classB],
      assetAliases: { [table]: { "table-id": "main.sales.orders" } },
    });
    const link = {
      pageId: a,
      category: "CHILD_OF",
      assetType: page,
      assetId: ref(b),
    };
    const created = await client.createPageAssetLink(link);
    expect(created.assetLink?.assetId).toBe(b);
    await expect(
      client.createPageAssetLink({ ...link, assetId: "pages/not-a-uuid" }),
    ).rejects.toMatchObject({ code: Code.InvalidArgument });
    await expect(
      client.createPageAssetLink({ ...link, assetId: a }),
    ).rejects.toMatchObject({ code: Code.InvalidArgument });
    expect(
      (await client.listPageAssetLinks({ pageId: a, category: "CHILD_OF" }))
        .assetLinks[0].assetId,
    ).toBe(b);
    const mapping = {
      pageId: a,
      category: "DATA_MAPPING",
      assetType: table,
      assetId: "table-id",
    };
    const first = await client.createPageAssetLink(mapping);
    const again = await client.createPageAssetLink({
      ...mapping,
      assetId: "main.sales.orders",
    });
    expect(again.assetLink?.name).toBe(first.assetLink?.name);
    expect(again.assetLink?.assetId).toBe("main.sales.orders");
    for (const assetId of ["main.sales.view", "main.sales.metric_view"]) {
      expect(
        (await client.createPageAssetLink({ ...mapping, assetId })).assetLink
          ?.assetId,
      ).toBe(assetId);
    }
    for (const assetType of [page, "ASSET_TYPE_EXTERNAL_URL"]) {
      await expect(
        client.createPageAssetLink({ ...mapping, assetType, assetId: b }),
      ).rejects.toMatchObject({ code: Code.InvalidArgument });
    }
  });

  it("enforces page sizes, scoped tokens, and readable canonical reference filters", async () => {
    const client = setup({
      pages: [
        classA,
        classB,
        {
          id: c,
          displayName: "Property",
          pageType: "PROPERTY",
          appliesTo: ref(a),
        },
      ],
      forbidden: [b],
    });
    const first = await client.listPages({ page: { maxResults: 1 } });
    expect(first.pages).toHaveLength(1);
    expect(first.page?.nextPageToken).toBeTruthy();
    expect(
      (
        await client.listPages({
          page: { maxResults: 1, pageToken: first.page?.nextPageToken },
        })
      ).pages,
    ).toHaveLength(1);
    await expect(
      client.listPages({
        pageType: "CLASS",
        page: { pageToken: first.page?.nextPageToken },
      }),
    ).rejects.toMatchObject({ code: Code.InvalidArgument });
    for (const maxResults of [0, 101])
      await expect(
        client.listPages({ page: { maxResults } }),
      ).rejects.toMatchObject({ code: Code.InvalidArgument });
    expect((await client.listPages({ appliesTo: ref(a) })).pages).toHaveLength(
      1,
    );
    expect((await client.listPages({ appliesTo: ref(b) })).pages).toHaveLength(
      0,
    );
    expect(
      (await client.listPages({ appliesTo: "pages/not-a-uuid" })).pages,
    ).toHaveLength(0);
  });

  it("does not accept another fake principal's page token", async () => {
    const client = setup({ pages: [classA, classB] });
    const other = setup({ pages: [classA, classB] });
    const first = await client.listPages({ page: { maxResults: 1 } });
    await other.listPages({ page: { maxResults: 1 } });
    await expect(
      other.listPages({
        page: { maxResults: 1, pageToken: first.page?.nextPageToken },
      }),
    ).rejects.toMatchObject({ code: Code.InvalidArgument });
  });

  it("accepts uppercase canonical UUIDs in reference filters", async () => {
    const id = "abcdefab-cdef-4abc-8def-abcdefabcdef";
    const client = setup({
      pages: [
        { id, displayName: "Class", pageType: "CLASS" },
        {
          id: b,
          displayName: "Property",
          pageType: "PROPERTY",
          appliesTo: ref(id),
        },
      ],
    });
    expect(
      (await client.listPages({ appliesTo: ref(id.toUpperCase()) })).pages,
    ).toHaveLength(1);
  });

  it("uses the server's default and maximum page sizes", async () => {
    const client = setup({
      pages: Array.from({ length: 101 }, (_, i) => ({
        id: String(i),
        displayName: String(i),
      })),
    });
    expect((await client.listPages({})).pages).toHaveLength(50);
    expect(
      (await client.listPages({ page: { maxResults: 100 } })).pages,
    ).toHaveLength(100);
  });

  it("validates typed updates and persists successful changes", async () => {
    const client = setup({
      pages: [
        classA,
        {
          id: b,
          displayName: "Relationship",
          pageType: "RELATIONSHIP",
          origin: ref(a),
          destination: ref(a),
          axioms: "before",
        },
      ],
    });
    await expect(
      client.updatePage({ pageId: a, datatype: "STRING" }),
    ).rejects.toMatchObject({
      code: Code.InvalidArgument,
      rawMessage: "datatype is only allowed for PROPERTY pages",
    });
    await expect(
      client.updatePage({ pageId: a, clearFields: ["axioms"] }),
    ).rejects.toMatchObject({
      code: Code.InvalidArgument,
      rawMessage: "axioms is only allowed for RELATIONSHIP pages",
    });
    await expect(
      client.updatePage({ pageId: a, description: "  " }),
    ).rejects.toMatchObject({
      code: Code.InvalidArgument,
      rawMessage: "description is required for a CLASS page",
    });
    await expect(
      client.updatePage({ pageId: b, axioms: "a".repeat(65537) }),
    ).rejects.toMatchObject({
      code: Code.InvalidArgument,
      rawMessage: "axioms must be at most 64 KiB in UTF-8",
    });
    await client.updatePage({ pageId: b, clearFields: ["axioms"] });
    expect((await client.getPage({ pageId: b })).page?.axioms).toBeUndefined();
  });

  it("isolates stored updates from the supplied fixtures", async () => {
    const fixture = { ...classA };
    const client = setup({ pages: [fixture] });
    await client.updatePage({ pageId: a, description: "New description" });
    expect((await client.getPage({ pageId: a })).page?.description).toBe(
      "New description",
    );
    expect(fixture.description).toBe("Class alpha");
  });

  it("requires typed references and permits self-endpoint relationships", async () => {
    const client = setup({ pages: [classA] });
    const base = { domain: "domains/finance", displayName: "Example" };
    await expect(
      client.createPage({ ...base, pageType: "PROPERTY", appliesTo: ref(a) }),
    ).rejects.toMatchObject({
      code: Code.InvalidArgument,
      rawMessage: "datatype is required",
    });
    await expect(
      client.createPage({ ...base, pageType: "PROPERTY", datatype: "STRING" }),
    ).rejects.toMatchObject({
      code: Code.InvalidArgument,
      rawMessage: "applies_to is required",
    });
    await expect(
      client.createPage({ ...base, pageType: "RELATIONSHIP", origin: ref(a) }),
    ).rejects.toMatchObject({
      code: Code.InvalidArgument,
      rawMessage: "destination is required",
    });
    const result = await client.createPage({
      ...base,
      pageType: "RELATIONSHIP",
      origin: ref(a),
      destination: ref(a),
    });
    expect(result.page?.origin).toBe(ref(a));
    expect(result.page?.destination).toBe(ref(a));
    expect(
      (await client.listPages({ pageType: "RELATIONSHIP", origin: ref(a) }))
        .pages,
    ).toHaveLength(1);
  });

  it("reports typed validation errors and observes UTF-16 and UTF-8 limits", async () => {
    const client = setup({
      pages: [classA],
      links: [
        {
          pageId: a,
          category: "DATA_MAPPING",
          assetType: table,
          assetId: "main.sales.orders",
        },
      ],
      tableColumns: {
        "main.sales.orders": ["Amount", "amount", "😀".repeat(127) + "a"],
      },
    });
    const base = { domain: "domains/finance", displayName: "Example" };
    await expect(
      client.createPage({ ...base, pageType: "CLASS" }),
    ).rejects.toMatchObject({
      code: Code.InvalidArgument,
      rawMessage: "description is required for a CLASS page",
    });
    await expect(
      client.createPage({
        ...base,
        pageType: "CLASS",
        description: "Class",
        datatype: "STRING",
      }),
    ).rejects.toMatchObject({
      code: Code.InvalidArgument,
      rawMessage: "datatype is only allowed for PROPERTY pages",
    });
    const relationship = {
      ...base,
      pageType: "RELATIONSHIP",
      origin: ref(a),
      destination: ref(a),
    };
    expect(
      (await client.createPage({ ...relationship, axioms: "a".repeat(65536) }))
        .page?.axioms,
    ).toHaveLength(65536);
    await expect(
      client.createPage({ ...relationship, axioms: "a".repeat(65537) }),
    ).rejects.toMatchObject({
      code: Code.InvalidArgument,
      rawMessage: "axioms must be at most 64 KiB in UTF-8",
    });
    const property = {
      ...base,
      pageType: "PROPERTY",
      datatype: "STRING",
      appliesTo: ref(a),
      dataMapping: { assetType: table, assetId: "main.sales.orders" },
    };
    expect(
      (await client.createPage({ ...property, column: "😀".repeat(127) + "a" }))
        .page?.column,
    ).toBe("😀".repeat(127) + "a");
    expect(
      (await client.createPage({ ...property, column: "Amount" })).page?.column,
    ).toBe("Amount");
    await expect(
      client.createPage({ ...property, column: "😀".repeat(128) }),
    ).rejects.toMatchObject({
      code: Code.InvalidArgument,
      rawMessage: "column must be at most 255 characters",
    });
    await expect(
      client.createPage({ ...property, column: "AMOUNT" }),
    ).rejects.toMatchObject({
      code: Code.InvalidArgument,
      rawMessage: "column must name an unambiguous table column",
    });
  });
});
