import type { MessageInitShape } from "@bufbuild/protobuf";
import { createClient } from "@connectrpc/connect";
import { useQuery, useTransport } from "@connectrpc/connect-query";
import { useInfiniteQuery } from "@tanstack/react-query";
import { SnippetFilterSchema, SnippetService } from "@/gen/uc/v1/snippet_pb";
// Takes the bare snippet ID; a replaced or removed snippet fails with NOT_FOUND.
export function useGetSnippet(id: string) {
  return useQuery(
    SnippetService.method.getSnippet,
    { snippetId: id },
    {
      enabled: !!id,
      select: (response) => response.snippet,
    },
  );
}

// Lists one page at a time; changing the filter starts a new pagination chain.
export function useSnippetPages(
  filter: MessageInitShape<typeof SnippetFilterSchema>,
) {
  const transport = useTransport();
  const client = createClient(SnippetService, transport);
  return useInfiniteQuery({
    queryKey: ["admin-snippets", filter],
    initialPageParam: "",
    queryFn: ({ pageParam, signal }) =>
      client.listSnippets(
        { filter, page: pageParam ? { pageToken: pageParam } : undefined },
        { signal },
      ),
    getNextPageParam: (last) => last.page?.nextPageToken || undefined,
  });
}
