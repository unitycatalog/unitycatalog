import { createFileRoute } from "@tanstack/react-router";
import PageNew from "@/pages/PageNew";
import SnippetPromotion from "@/pages/SnippetPromotion";
import { searchParamString } from "@/lib/uc";
export const Route = createFileRoute("/_authed/pages/new")({
  validateSearch: (
    search: Record<string, unknown>,
  ): { fromSnippet?: string } => ({
    fromSnippet: searchParamString(search.fromSnippet) || undefined,
  }),
  component: () => {
    const { fromSnippet } = Route.useSearch();
    return fromSnippet ? (
      <SnippetPromotion snippetId={fromSnippet} />
    ) : (
      <PageNew />
    );
  },
});
