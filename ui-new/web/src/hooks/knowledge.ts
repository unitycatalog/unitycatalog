import { createClient } from "@connectrpc/connect";
import { createConnectQueryKey, useTransport } from "@connectrpc/connect-query";
import { useQuery as useTanstackQuery } from "@tanstack/react-query";
import { KnowledgeService } from "@/gen/uc/v1/knowledge_pb";
import { collectAllPages } from "@/hooks/query";

// Sources are bounded, so the list is drained to completion.
export function useListKnowledgeSources() {
  const transport = useTransport();
  const client = createClient(KnowledgeService, transport);
  const input = {};
  return useTanstackQuery({
    queryKey: createConnectQueryKey({
      schema: KnowledgeService.method.listKnowledgeSources,
      input,
      transport,
      cardinality: "finite",
    }),
    queryFn: ({ signal }) =>
      collectAllPages(
        (pageToken, requestSignal) =>
          client.listKnowledgeSources(
            { ...input, page: pageToken ? { pageToken } : undefined },
            { signal: requestSignal },
          ),
        "sources",
        signal,
      ),
  });
}
