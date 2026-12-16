import { describe, expect, it } from "vitest";
import { waitFor } from "@testing-library/react";
import { create } from "@bufbuild/protobuf";
import { PageSchema } from "@/gen/uc/v1/page_pb";
import { renderHookWithProviders } from "@/test/providers";
import {
  typedPageRpc,
  type FakeLink,
  type FakePage,
} from "@/test/typedPageFakes";
import { useClassModel, usePageRelationLinks } from "@/hooks/pageModel";

const customerA: FakePage = {
  id: "11111111-1111-4111-8111-111111111111",
  displayName: "Customer",
  pageType: "CLASS",
};
const customerB: FakePage = {
  id: "22222222-2222-4222-8222-222222222222",
  displayName: "Customer",
  pageType: "CLASS",
  domain: "domains/zebra",
};
const party: FakePage = {
  id: "55555555-5555-4555-8555-555555555555",
  displayName: "Party",
  pageType: "CLASS",
};
const partner: FakePage = {
  id: "66666666-6666-4666-8666-666666666666",
  displayName: "Partner",
  pageType: "CLASS",
};
const order: FakePage = {
  id: "33333333-3333-4333-8333-333333333333",
  displayName: "Order",
  pageType: "CLASS",
};

const property = (id: string, appliesTo: string): FakePage => ({
  id,
  displayName: id,
  pageType: "PROPERTY",
  appliesTo,
  datatype: "STRING",
});

const relationship = (
  id: string,
  origin: string,
  destination: string,
): FakePage => ({
  id,
  displayName: id,
  pageType: "RELATIONSHIP",
  origin,
  destination,
});

describe("class model reads", () => {
  it("class_property_and_endpoint_queries_drain_all_pages", async () => {
    const fake = typedPageRpc({
      pages: [
        customerA,
        property("p1", "pages/11111111-1111-4111-8111-111111111111"),
        property("p2", "pages/11111111-1111-4111-8111-111111111111"),
        property("p3", "pages/11111111-1111-4111-8111-111111111111"),
        relationship(
          "out1",
          "pages/11111111-1111-4111-8111-111111111111",
          "pages/33333333-3333-4333-8333-333333333333",
        ),
        relationship(
          "out2",
          "pages/11111111-1111-4111-8111-111111111111",
          "pages/33333333-3333-4333-8333-333333333333",
        ),
        relationship(
          "out3",
          "pages/11111111-1111-4111-8111-111111111111",
          "pages/55555555-5555-4555-8555-555555555555",
        ),
        relationship(
          "in1",
          "pages/55555555-5555-4555-8555-555555555555",
          "pages/11111111-1111-4111-8111-111111111111",
        ),
        relationship(
          "in2",
          "pages/33333333-3333-4333-8333-333333333333",
          "pages/11111111-1111-4111-8111-111111111111",
        ),
        relationship(
          "in3",
          "pages/66666666-6666-4666-8666-666666666666",
          "pages/11111111-1111-4111-8111-111111111111",
        ),
        ...Array.from({ length: 48 }, (_, i) =>
          property(`extra-p${i}`, "pages/11111111-1111-4111-8111-111111111111"),
        ),
        ...Array.from({ length: 48 }, (_, i) =>
          relationship(
            `extra-out${i}`,
            "pages/11111111-1111-4111-8111-111111111111",
            "pages/33333333-3333-4333-8333-333333333333",
          ),
        ),
        ...Array.from({ length: 48 }, (_, i) =>
          relationship(
            `extra-in${i}`,
            "pages/33333333-3333-4333-8333-333333333333",
            "pages/11111111-1111-4111-8111-111111111111",
          ),
        ),
      ],
    });
    const { result } = renderHookWithProviders(
      () => useClassModel("pages/11111111-1111-4111-8111-111111111111"),
      { rpc: { pages: fake.pages } },
    );
    await waitFor(() => {
      expect(result.current.properties.isSuccess).toBe(true);
      expect(result.current.outgoing.isSuccess).toBe(true);
      expect(result.current.incoming.isSuccess).toBe(true);
    });
    expect(result.current.properties.data?.pages.map((p) => p.name)).toEqual([
      "pages/p1",
      "pages/p2",
      "pages/p3",
      ...Array.from({ length: 48 }, (_, i) => `pages/extra-p${i}`),
    ]);
    expect(result.current.outgoing.data?.pages).toHaveLength(51);
    expect(result.current.incoming.data?.pages).toHaveLength(51);
    // Each read has 51 rows at the default page size of 50.
    expect(fake.listCalls.filter((call) => call.pageToken !== "")).toHaveLength(
      3,
    );
    expect(fake.listCalls).toContainEqual(
      expect.objectContaining({
        pageType: "PROPERTY",
        appliesTo: "pages/11111111-1111-4111-8111-111111111111",
      }),
    );
    expect(fake.listCalls).toContainEqual(
      expect.objectContaining({
        pageType: "RELATIONSHIP",
        destination: "pages/11111111-1111-4111-8111-111111111111",
      }),
    );
  });

  it("cross_domain_property_is_included", async () => {
    const fake = typedPageRpc({
      pages: [
        customerA,
        {
          ...property("region", "pages/11111111-1111-4111-8111-111111111111"),
          domain: "domains/zebra",
        },
      ],
    });
    const { result } = renderHookWithProviders(
      () => useClassModel("pages/11111111-1111-4111-8111-111111111111"),
      { rpc: { pages: fake.pages } },
    );
    await waitFor(() => expect(result.current.properties.isSuccess).toBe(true));
    expect(result.current.properties.data?.pages.map((p) => p.name)).toEqual([
      "pages/region",
    ]);
    // No domain or state restriction is sent with the reads.
    expect(fake.listCalls.every((call) => call.domain === undefined)).toBe(
      true,
    );
  });

  it("same_named_classes_keep_their_own_properties", async () => {
    const fake = typedPageRpc({
      pages: [
        customerA,
        customerB,
        property("email", "pages/11111111-1111-4111-8111-111111111111"),
        property("phone", "pages/22222222-2222-4222-8222-222222222222"),
      ],
    });
    const { result } = renderHookWithProviders(
      () => useClassModel("pages/22222222-2222-4222-8222-222222222222"),
      { rpc: { pages: fake.pages } },
    );
    await waitFor(() => expect(result.current.properties.isSuccess).toBe(true));
    expect(result.current.properties.data?.pages.map((p) => p.name)).toEqual([
      "pages/phone",
    ]);
  });

  it("precanned_link_selection_skips_unrelated_links", async () => {
    const links: FakeLink[] = [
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
      {
        pageId: "33333333-3333-4333-8333-333333333333",
        category: "EQUIVALENT_TO",
        assetType: "ASSET_TYPE_ACCOUNT_PAGE",
        assetId: "pages/55555555-5555-4555-8555-555555555555",
      },
    ];
    const fake = typedPageRpc({
      pages: [customerA, party, partner, order],
      links,
    });
    const current = create(PageSchema, {
      name: "pages/11111111-1111-4111-8111-111111111111",
      pageType: "CLASS",
    });
    const { result } = renderHookWithProviders(
      () => usePageRelationLinks(current),
      { rpc: { pages: fake.pages } },
    );
    await waitFor(() => expect(result.current.data).toBeDefined());
    expect(result.current.data).toHaveLength(2);
    expect(result.current.data).toEqual(
      expect.arrayContaining([
        {
          category: "CHILD_OF",
          sourceId: "11111111-1111-4111-8111-111111111111",
          targetId: "55555555-5555-4555-8555-555555555555",
          linkName: "pageAssetLinks/0",
        },
        {
          category: "REPLACES",
          sourceId: "66666666-6666-4666-8666-666666666666",
          targetId: "11111111-1111-4111-8111-111111111111",
          linkName: "pageAssetLinks/1",
        },
      ]),
    );
  });

  it("default_page_makes_no_class_reads", async () => {
    const fake = typedPageRpc({ pages: [customerA] });
    const current = create(PageSchema, {
      name: "pages/notes",
      pageType: "",
    });
    const { result } = renderHookWithProviders(
      () => usePageRelationLinks(current),
      { rpc: { pages: fake.pages } },
    );
    await waitFor(() => expect(result.current.data).toEqual([]));
    expect(fake.listCalls).toEqual([]);
  });
});

describe("relationship page link reads", () => {
  it("relationship_scan_reads_only_relationship_categories", async () => {
    const relations: FakePage[] = [
      relationship(
        "77777777-7777-4777-8777-777777777777",
        "pages/11111111-1111-4111-8111-111111111111",
        "pages/33333333-3333-4333-8333-333333333333",
      ),
      relationship(
        "88888888-8888-4888-8888-888888888888",
        "pages/44444444-4444-4444-8444-444444444444",
        "pages/11111111-1111-4111-8111-111111111111",
      ),
      relationship(
        "99999999-9999-4999-8999-999999999999",
        "pages/11111111-1111-4111-8111-111111111111",
        "pages/11111111-1111-4111-8111-111111111111",
      ),
    ];
    const fake = typedPageRpc({
      pages: [customerA, order, ...relations],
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
        {
          pageId: "11111111-1111-4111-8111-111111111111",
          category: "CHILD_OF",
          assetType: "ASSET_TYPE_ACCOUNT_PAGE",
          assetId: "pages/33333333-3333-4333-8333-333333333333",
        },
      ],
    });
    const current = create(PageSchema, {
      name: "pages/88888888-8888-4888-8888-888888888888",
      pageType: "RELATIONSHIP",
    });
    const { result } = renderHookWithProviders(
      () => usePageRelationLinks(current),
      { rpc: { pages: fake.pages } },
    );
    await waitFor(() => expect(result.current.data).toBeDefined());
    expect(result.current.data).toEqual([
      {
        category: "CHILD_RELATIONSHIP_OF",
        sourceId: "77777777-7777-4777-8777-777777777777",
        targetId: "88888888-8888-4888-8888-888888888888",
        linkName: "pageAssetLinks/0",
      },
    ]);
    expect(
      fake.listCalls.every((call) => call.pageType === "RELATIONSHIP"),
    ).toBe(true);
  });
});
