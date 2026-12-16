import { createClient } from "@connectrpc/connect";
import {
  createConnectQueryKey,
  useMutation,
  useQuery,
  useTransport,
} from "@connectrpc/connect-query";
import {
  useMutation as useTanstackMutation,
  useQuery as useTanstackQuery,
  useQueryClient,
} from "@tanstack/react-query";
import { PageService, PageState } from "@/gen/uc/v1/page_pb";
import { collectAllPages, useInvalidateMethod } from "@/hooks/query";

const publishedPagesStaleTime = Infinity;
const pageLinksStaleTime = Infinity;

export type PageListFilter = {
  domain?: string;
  state?: PageState;
  pageType?: string;
  appliesTo?: string;
  origin?: string;
  destination?: string;
};

// Pages are drained to completion so tab counts show full totals. `enabled`
// is false while a typed filter's reference is still empty.
export function useListPages(filter: PageListFilter, enabled = true) {
  const transport = useTransport();
  const client = createClient(PageService, transport);
  const input = filter;
  return useTanstackQuery({
    queryKey: createConnectQueryKey({
      schema: PageService.method.listPages,
      input,
      transport,
      cardinality: "finite",
    }),
    enabled,
    staleTime:
      input.state === PageState.PUBLISHED ? publishedPagesStaleTime : undefined,
    gcTime: input.state === PageState.PUBLISHED ? Infinity : undefined,
    queryFn: ({ signal }) =>
      collectAllPages(
        (pageToken, requestSignal) =>
          client.listPages(
            { ...input, page: pageToken ? { pageToken } : undefined },
            { signal: requestSignal },
          ),
        "pages",
        signal,
      ),
  });
}

export function useGetPage(pageId: string) {
  return useQuery(
    PageService.method.getPage,
    { pageId },
    {
      enabled: !!pageId,
      select: (response) => response.page,
    },
  );
}

export function useCreatePage() {
  const invalidateList = useInvalidateMethod(PageService.method.listPages);
  const invalidateLinks = useInvalidateMethod(
    PageService.method.listPageAssetLinks,
  );
  return useMutation(PageService.method.createPage, {
    onSuccess: () => {
      invalidateList();
      invalidateLinks();
    },
  });
}

export function useUpdatePage() {
  const invalidateList = useInvalidateMethod(PageService.method.listPages);
  const invalidateDetail = useInvalidateMethod(PageService.method.getPage);
  const invalidateLinks = useInvalidateMethod(
    PageService.method.listPageAssetLinks,
  );
  return useMutation(PageService.method.updatePage, {
    onSuccess: () => {
      invalidateList();
      invalidateDetail();
      invalidateLinks();
    },
  });
}

export function useDeletePage() {
  const invalidateList = useInvalidateMethod(PageService.method.listPages);
  const markDetailStale = useInvalidateMethod(PageService.method.getPage, {
    refetch: false,
  });
  const markLinksStale = useInvalidateMethod(
    PageService.method.listPageAssetLinks,
    { refetch: false },
  );
  return useMutation(PageService.method.deletePage, {
    onSuccess: () => {
      invalidateList();
      markDetailStale();
      markLinksStale();
    },
  });
}

export function useListPageAssetLinks(pageId: string, category: string) {
  const transport = useTransport();
  const client = createClient(PageService, transport);
  const input = { pageId, category };
  return useTanstackQuery({
    queryKey: createConnectQueryKey({
      schema: PageService.method.listPageAssetLinks,
      input,
      transport,
      cardinality: "finite",
    }),
    enabled: !!pageId,
    queryFn: ({ signal }) =>
      collectAllPages(
        (pageToken, requestSignal) =>
          client.listPageAssetLinks(
            { ...input, page: pageToken ? { pageToken } : undefined },
            { signal: requestSignal },
          ),
        "assetLinks",
        signal,
      ),
  });
}

// The asset-link categories the UI reads when no categories are given (see
// PageDetails).
const pageLinkCategories = ["SOURCE", "RELATED_ASSETS"] as const;

// The most page-link lists fetched at once, so a large domain does not open
// an unbounded number of requests.
const maxPageLinkFetches = 6;

export type PageLinkEntry = {
  pageId: string;
  category: string;
  name: string;
  assetType: string;
  assetScopeId: string;
  assetId: string;
};

// useListAllPageAssetLinks drains the asset links of every listed page, in the
// given categories, into one flat list — for views that need all of a domain's
// page links at once instead of per-page sections. The query key extends the
// listPageAssetLinks method key, so the link and page mutations that invalidate
// that method invalidate this aggregate too.
export function useListAllPageAssetLinks(
  pageIds: string[],
  categories: readonly string[] = pageLinkCategories,
) {
  const transport = useTransport();
  const client = createClient(PageService, transport);
  return useTanstackQuery({
    queryKey: [
      ...createConnectQueryKey({
        schema: PageService.method.listPageAssetLinks,
        cardinality: "finite",
      }),
      [...pageIds].sort().join(","),
      [...categories].sort().join(","),
    ],
    queryFn: async ({ signal }) => {
      const lists = pageIds.flatMap((pageId) =>
        categories.map((category) => ({ pageId, category })),
      );
      const groups = await mapLimited(
        lists,
        maxPageLinkFetches,
        signal,
        ({ pageId, category }, runSignal) =>
          collectAllPages(
            (pageToken, requestSignal) =>
              client.listPageAssetLinks(
                {
                  pageId,
                  category,
                  page: pageToken ? { pageToken } : undefined,
                },
                { signal: requestSignal },
              ),
            "assetLinks",
            runSignal,
          ).then((response) =>
            response.assetLinks.map((link): PageLinkEntry => ({
              pageId,
              category,
              name: link.name,
              assetType: link.assetType,
              assetScopeId: link.assetScopeId,
              assetId: link.assetId,
            })),
          ),
      );
      return groups.flat();
    },
    enabled: pageIds.length > 0,
  });
}

type PageLinkRequest = { pageId: string; category: string };
type PageLinkFailure = PageLinkRequest & { error: Error };
type PartialPageLinks = { links: PageLinkEntry[]; failures: PageLinkFailure[] };

// A table's Knowledge panel keeps successful link lists when another list fails.
export function useListAllPageAssetLinksPartial(
  pageIds: string[],
  categories: readonly string[],
) {
  const transport = useTransport();
  const client = createClient(PageService, transport);
  const queryClient = useQueryClient();
  const queryKey = [
    ...createConnectQueryKey({
      schema: PageService.method.listPageAssetLinks,
      cardinality: "finite",
    }),
    "partial",
    [...pageIds].sort().join(","),
    [...categories].sort().join(","),
  ];
  const fetchLinks = async (
    { pageId, category }: PageLinkRequest,
    signal: AbortSignal,
  ) => {
    const response = await collectAllPages(
      (pageToken, innerSignal) =>
        client.listPageAssetLinks(
          { pageId, category, page: pageToken ? { pageToken } : undefined },
          { signal: innerSignal },
        ),
      "assetLinks",
      signal,
    );
    return response.assetLinks.map((link): PageLinkEntry => ({
      pageId,
      category,
      name: link.name,
      assetType: link.assetType,
      assetScopeId: link.assetScopeId,
      assetId: link.assetId,
    }));
  };
  const query = useTanstackQuery({
    queryKey,
    enabled: pageIds.length > 0,
    staleTime: pageLinksStaleTime,
    queryFn: async ({ signal }): Promise<PartialPageLinks> => {
      const requests = pageIds.flatMap((pageId) =>
        categories.map((category) => ({ pageId, category })),
      );
      const groups = await mapLimited(
        requests,
        maxPageLinkFetches,
        signal,
        async (request, requestSignal) => {
          try {
            return { links: await fetchLinks(request, requestSignal) };
          } catch (error) {
            requestSignal.throwIfAborted();
            return {
              links: [] as PageLinkEntry[],
              failure: {
                ...request,
                error:
                  error instanceof Error
                    ? error
                    : new Error("Could not load page links."),
              },
            };
          }
        },
      );
      return {
        links: groups.flatMap((group) => group.links),
        failures: groups.flatMap((group) =>
          group.failure ? [group.failure] : [],
        ),
      };
    },
  });
  const retry = useTanstackMutation({
    mutationFn: ({
      request,
    }: {
      request: PageLinkRequest;
      key: typeof queryKey;
    }) => fetchLinks(request, new AbortController().signal),
    onSuccess: (newLinks, { request, key }) =>
      queryClient.setQueryData<PartialPageLinks>(
        key,
        (previous) =>
          previous && {
            links: [
              ...previous.links.filter(
                (item) =>
                  item.pageId !== request.pageId ||
                  item.category !== request.category,
              ),
              ...newLinks,
            ],
            failures: previous.failures.filter(
              (item) =>
                item.pageId !== request.pageId ||
                item.category !== request.category,
            ),
          },
      ),
    onError: (error, { request, key }) =>
      queryClient.setQueryData<PartialPageLinks>(
        key,
        (previous) =>
          previous && {
            ...previous,
            failures: previous.failures.map((item) =>
              item.pageId === request.pageId &&
              item.category === request.category
                ? { ...item, error }
                : item,
            ),
          },
      ),
  });
  return {
    ...query,
    retryFailure: (request: PageLinkRequest) =>
      retry.mutate({ request, key: queryKey }),
    isRetrying: retry.isPending,
  };
}

// mapLimited runs `run` over `items` with at most `limit` runs in flight. The
// runs share a signal that aborts when the caller's signal does or when any run
// rejects. A worker checks that signal before it takes the next item, so once a
// run fails no new run starts, and the runs still in flight are aborted.
async function mapLimited<T, R>(
  items: readonly T[],
  limit: number,
  signal: AbortSignal,
  run: (item: T, runSignal: AbortSignal) => Promise<R>,
): Promise<R[]> {
  const controller = new AbortController();
  const abort = () => controller.abort(signal.reason);
  signal.addEventListener("abort", abort, { once: true });
  if (signal.aborted) abort();
  const results: R[] = [];
  let next = 0;
  const worker = async () => {
    while (next < items.length) {
      controller.signal.throwIfAborted();
      const index = next++;
      try {
        results[index] = await run(items[index], controller.signal);
      } catch (error) {
        controller.abort(error);
        throw error;
      }
    }
  };
  try {
    await Promise.all(
      Array.from({ length: Math.min(limit, items.length) }, worker),
    );
  } finally {
    signal.removeEventListener("abort", abort);
  }
  return results;
}

// useInvalidateLinkedPages marks the reads a link change moves: the page's
// detail, the page lists, and every page-link read.
function useInvalidateLinkedPages() {
  const invalidateList = useInvalidateMethod(PageService.method.listPages);
  const invalidateDetail = useInvalidateMethod(PageService.method.getPage);
  const invalidateLinks = useInvalidateMethod(
    PageService.method.listPageAssetLinks,
  );
  return () => {
    invalidateList();
    invalidateDetail();
    invalidateLinks();
  };
}

export function useCreatePageAssetLink() {
  const invalidate = useInvalidateLinkedPages();
  return useMutation(PageService.method.createPageAssetLink, {
    onSuccess: invalidate,
  });
}

export function useDeletePageAssetLink() {
  const invalidate = useInvalidateLinkedPages();
  return useMutation(PageService.method.deletePageAssetLink, {
    onSuccess: invalidate,
  });
}
