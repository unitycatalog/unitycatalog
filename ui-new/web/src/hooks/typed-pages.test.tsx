import { describe, expect, it } from "vitest";
import { act, waitFor } from "@testing-library/react";
import { createConnectQueryKey } from "@connectrpc/connect-query";
import type { ListPagesRequest } from "@/gen/uc/v1/page_pb";
import { PageService } from "@/gen/uc/v1/page_pb";
import {
  useCreatePage,
  useCreatePageAssetLink,
  useDeletePage,
  useDeletePageAssetLink,
  useListAllPageAssetLinks,
  useListPages,
  useUpdatePage,
} from "@/hooks/pages";
import {
  makeQueryClient,
  renderHookWithProviders,
  type RpcHandlers,
} from "@/test/providers";

const summary = (name: string) => ({
  name,
  displayName: name,
  domain: "domains/finance",
});

const pause = (ms: number) =>
  act(() => new Promise((resolve) => setTimeout(resolve, ms)));

describe("useListPages typed filters", () => {
  it.each([
    ["page type", { pageType: "PROPERTY" }],
    ["applies to", { appliesTo: "pages/c1" }],
    ["origin", { origin: "pages/r1" }],
    ["destination", { destination: "pages/r1" }],
  ])("drains two pages filtered by %s", async (_, filter) => {
    const requests: ListPagesRequest[] = [];
    const rpc: RpcHandlers = {
      pages: {
        listPages: (request) => {
          requests.push(request);
          return request.page?.pageToken === "next"
            ? { pages: [summary("pages/p2")] }
            : {
                pages: [summary("pages/p1")],
                page: { nextPageToken: "next" },
              };
        },
      },
    };
    const { result } = renderHookWithProviders(() => useListPages(filter), {
      rpc,
    });

    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(result.current.data?.pages.map(({ name }) => name)).toEqual([
      "pages/p1",
      "pages/p2",
    ]);
    expect(requests).toHaveLength(2);
    expect(requests[0]).toMatchObject(filter);
    expect(requests[1]).toMatchObject({
      ...filter,
      page: { pageToken: "next" },
    });
  });

  it("keeps the cached pages of each typed filter apart", async () => {
    const rpc: RpcHandlers = {
      pages: {
        listPages: (request) => ({
          pages: [
            summary(
              `pages/${request.pageType ?? ""}|${request.origin ?? ""}|${request.appliesTo ?? ""}`,
            ),
          ],
        }),
      },
    };
    const { result } = renderHookWithProviders(
      () => ({
        byType: useListPages({ pageType: "CLASS" }),
        byOrigin: useListPages({ origin: "pages/c1" }),
      }),
      { rpc },
    );

    await waitFor(() => expect(result.current.byOrigin.isSuccess).toBe(true));
    expect(result.current.byType.data?.pages[0].name).toBe("pages/CLASS||");
    expect(result.current.byOrigin.data?.pages[0].name).toBe(
      "pages/|pages/c1|",
    );
  });

  it("rejects a repeated page token", async () => {
    const rpc: RpcHandlers = {
      pages: {
        listPages: () => ({ pages: [], page: { nextPageToken: "same" } }),
      },
    };
    const { result } = renderHookWithProviders(
      () => useListPages({ pageType: "RELATIONSHIP" }),
      { rpc },
    );

    await waitFor(() => expect(result.current.isError).toBe(true));
    expect(result.current.error?.message).toContain("repeated page token");
  });

  it("sends nothing while an endpoint reference is empty", async () => {
    let calls = 0;
    const rpc: RpcHandlers = {
      pages: {
        listPages: () => {
          calls++;
          return { pages: [] };
        },
      },
    };
    const reference = "";
    const { result } = renderHookWithProviders(
      () => useListPages({ appliesTo: reference }, reference !== ""),
      { rpc },
    );

    await pause(20);
    expect(calls).toBe(0);
    expect(result.current.fetchStatus).toBe("idle");
  });
});

describe("useListAllPageAssetLinks", () => {
  it("keeps each category's links apart and reports their metadata", async () => {
    const rpc: RpcHandlers = {
      pages: {
        listPageAssetLinks: (request) => ({
          assetLinks: [
            {
              name: `pages/${request.pageId}/asset-link-categories/${request.category}/asset-links/l1`,
              assetType:
                request.category === "DATA_MAPPING"
                  ? "ASSET_TYPE_UC_TABLE"
                  : "ASSET_TYPE_ACCOUNT_PAGE",
              assetScopeId: "metastore-id",
              assetId:
                request.category === "DATA_MAPPING"
                  ? "main.sales.orders"
                  : "22222222-2222-4222-8222-222222222222",
            },
          ],
        }),
      },
    };
    const { result } = renderHookWithProviders(
      () => ({
        mapping: useListAllPageAssetLinks(["p1"], ["DATA_MAPPING"]),
        children: useListAllPageAssetLinks(["p1"], ["CHILD_OF"]),
        defaults: useListAllPageAssetLinks(["p1"]),
      }),
      { rpc },
    );

    await waitFor(() => expect(result.current.defaults.isSuccess).toBe(true));
    expect(result.current.mapping.data).toEqual([
      {
        pageId: "p1",
        category: "DATA_MAPPING",
        name: "pages/p1/asset-link-categories/DATA_MAPPING/asset-links/l1",
        assetType: "ASSET_TYPE_UC_TABLE",
        assetScopeId: "metastore-id",
        assetId: "main.sales.orders",
      },
    ]);
    expect(result.current.children.data?.[0].category).toBe("CHILD_OF");
    expect(result.current.children.data?.[0].assetId).toBe(
      "22222222-2222-4222-8222-222222222222",
    );
    expect(
      result.current.defaults.data?.map(({ category }) => category),
    ).toEqual(["SOURCE", "RELATED_ASSETS"]);
  });

  it("fetches at most six page-category lists at a time", async () => {
    let inFlight = 0;
    let maxInFlight = 0;
    let started = 0;
    const pageIds = Array.from({ length: 10 }, (_, i) => `p${i}`);
    const rpc: RpcHandlers = {
      pages: {
        listPageAssetLinks: async () => {
          started++;
          inFlight++;
          maxInFlight = Math.max(maxInFlight, inFlight);
          await new Promise((resolve) => setTimeout(resolve, 5));
          inFlight--;
          return { assetLinks: [] };
        },
      },
    };
    const { result } = renderHookWithProviders(
      () => useListAllPageAssetLinks(pageIds),
      { rpc },
    );

    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(started).toBe(20);
    expect(maxInFlight).toBe(6);
  });

  it("starts no further fetches after one fails", async () => {
    let started = 0;
    const pageIds = Array.from({ length: 20 }, (_, i) => `p${i}`);
    const rpc: RpcHandlers = {
      pages: {
        listPageAssetLinks: async (request) => {
          started++;
          if (request.pageId === "p0") throw new Error("boom");
          await new Promise((resolve) => setTimeout(resolve, 20));
          return { assetLinks: [] };
        },
      },
    };
    const { result } = renderHookWithProviders(
      () => useListAllPageAssetLinks(pageIds, ["SOURCE"]),
      { rpc },
    );

    await waitFor(() => expect(result.current.isError).toBe(true));
    const startedAtFailure = started;
    // The six-in-flight pool takes six items at once. Once one fails, no
    // worker takes another, so the count stops at the pool size.
    await pause(150);
    expect(started).toBe(startedAtFailure);
    expect(started).toBeLessThanOrEqual(6);
  });

  it("starts no further fetches once it is unmounted", async () => {
    let started = 0;
    const pageIds = Array.from({ length: 30 }, (_, i) => `p${i}`);
    const rpc: RpcHandlers = {
      pages: {
        listPageAssetLinks: async () => {
          started++;
          await new Promise((resolve) => setTimeout(resolve, 20));
          return { assetLinks: [] };
        },
      },
    };
    const { unmount } = renderHookWithProviders(
      () => useListAllPageAssetLinks(pageIds, ["SOURCE"]),
      { rpc },
    );

    await waitFor(() => expect(started).toBeGreaterThan(0));
    const startedAtUnmount = started;
    unmount();
    // Requests already in flight finish; no worker may take another page.
    await pause(150);
    expect(started).toBe(startedAtUnmount);
    expect(started).toBeLessThan(pageIds.length);
  });
});

describe("typed page invalidation", () => {
  it("refetches page lists and page links after each page and link change", async () => {
    let lists = 0;
    let linkReads = 0;
    const client = makeQueryClient();
    const rpc: RpcHandlers = {
      pages: {
        listPages: () => {
          lists++;
          return { pages: [] };
        },
        listPageAssetLinks: () => {
          linkReads++;
          return { assetLinks: [] };
        },
      },
    };
    const { result } = renderHookWithProviders(
      () => ({
        pages: useListPages({ pageType: "PROPERTY" }),
        links: useListAllPageAssetLinks(["p1"], ["CHILD_OF"]),
        create: useCreatePage(),
        update: useUpdatePage(),
        remove: useDeletePage(),
        link: useCreatePageAssetLink(),
        unlink: useDeletePageAssetLink(),
      }),
      { rpc, client },
    );
    await waitFor(() => expect(result.current.links.isSuccess).toBe(true));
    // A page delete marks the link reads stale without refetching them: the
    // page's detail is leaving with it, so its old links are not re-read.
    const linkQueries = () =>
      client.getQueryCache().findAll({
        queryKey: createConnectQueryKey({
          schema: PageService.method.listPageAssetLinks,
          cardinality: "finite",
        }),
      });
    const mutations = [
      {
        mutate: () =>
          result.current.create.mutateAsync({
            domain: "domains/finance",
            displayName: "Amount",
            pageType: "PROPERTY",
          }),
        refetchesLinks: true,
      },
      {
        mutate: () =>
          result.current.update.mutateAsync({
            pageId: "p1",
            description: "Booked revenue",
          }),
        refetchesLinks: true,
      },
      {
        mutate: () => result.current.remove.mutateAsync({ pageId: "p1" }),
        refetchesLinks: false,
      },
      {
        mutate: () =>
          result.current.link.mutateAsync({
            pageId: "p1",
            category: "CHILD_OF",
            assetType: "ASSET_TYPE_ACCOUNT_PAGE",
            assetId: "pages/p2",
          }),
        refetchesLinks: true,
      },
      {
        mutate: () =>
          result.current.unlink.mutateAsync({
            pageId: "p1",
            category: "CHILD_OF",
            linkId: "l1",
          }),
        refetchesLinks: true,
      },
    ];
    for (const { mutate, refetchesLinks } of mutations) {
      const listsBefore = lists;
      const linksBefore = linkReads;
      await act(async () => {
        await mutate();
      });
      await waitFor(() => expect(lists).toBeGreaterThan(listsBefore));
      if (refetchesLinks) {
        await waitFor(() => expect(linkReads).toBeGreaterThan(linksBefore));
      } else {
        await waitFor(() =>
          expect(linkQueries().some((query) => query.state.isInvalidated)).toBe(
            true,
          ),
        );
        expect(linkReads).toBe(linksBefore);
      }
    }
  });
});
