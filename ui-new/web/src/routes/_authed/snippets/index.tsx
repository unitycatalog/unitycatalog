import { createFileRoute } from "@tanstack/react-router";
import Snippets from "@/pages/Snippets";
import { searchParamString } from "@/lib/uc";
export const Route = createFileRoute("/_authed/snippets/")({
  validateSearch: (
    search: Record<string, unknown>,
  ): { source?: string; domain?: string; table?: string } => ({
    source: searchParamString(search.source) || undefined,
    domain: searchParamString(search.domain) || undefined,
    table: searchParamString(search.table) || undefined,
  }),
  component: () => <Snippets {...Route.useSearch()} />,
});
