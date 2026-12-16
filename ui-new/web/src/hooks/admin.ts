import { Code, ConnectError, createClient } from "@connectrpc/connect";
import { useTransport } from "@connectrpc/connect-query";
import { useQuery } from "@tanstack/react-query";
import { SnippetService } from "@/gen/uc/v1/snippet_pb";

// The API has no current-user admin flag. Its admin-only list is the probe;
// identity changes clear the query cache in AuthProvider.
export function useMetastoreAdmin() {
  const transport = useTransport();
  return useQuery({
    queryKey: ["metastore-admin"],
    staleTime: Infinity,
    gcTime: Infinity,
    queryFn: async ({ signal }) => {
      try {
        await createClient(SnippetService, transport).listSnippets(
          { page: { maxResults: 1 } },
          { signal },
        );
        return true;
      } catch (error) {
        if (
          error instanceof ConnectError &&
          error.code === Code.PermissionDenied
        )
          return false;
        throw error;
      }
    },
  });
}
