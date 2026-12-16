import { createClient } from "@connectrpc/connect";
import {
  createConnectQueryKey,
  useMutation,
  useQuery,
  useTransport,
} from "@connectrpc/connect-query";
import { useQuery as useTanstackQuery } from "@tanstack/react-query";
import { DomainService } from "@/gen/uc/v1/domain_pb";
import { collectAllPages, useInvalidateMethod } from "@/hooks/query";

// Domains are flat and bounded, so the list is drained to completion.
export function useListDomains() {
  const transport = useTransport();
  const client = createClient(DomainService, transport);
  return useTanstackQuery({
    queryKey: createConnectQueryKey({
      schema: DomainService.method.listDomains,
      input: {},
      transport,
      cardinality: "finite",
    }),
    queryFn: ({ signal }) =>
      collectAllPages(
        (pageToken, requestSignal) =>
          client.listDomains(
            { page: pageToken ? { pageToken } : undefined },
            { signal: requestSignal },
          ),
        "domains",
        signal,
      ),
  });
}

export function useGetDomain(domainId: string) {
  return useQuery(
    DomainService.method.getDomain,
    { domainId },
    {
      enabled: !!domainId,
      select: (response) => response.domain,
    },
  );
}

export function useListDomainAssets(domainId: string) {
  return useQuery(
    DomainService.method.listDomainAssets,
    { domainId },
    {
      enabled: !!domainId,
      select: (response) => response.assets,
    },
  );
}

export function useCreateDomain() {
  const invalidate = useInvalidateMethod(DomainService.method.listDomains);
  return useMutation(DomainService.method.createDomain, {
    onSuccess: invalidate,
  });
}
