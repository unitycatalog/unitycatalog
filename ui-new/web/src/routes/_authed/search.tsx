import { createFileRoute, redirect } from "@tanstack/react-router";
import SearchPage, { parseSearchParams } from "@/pages/SearchPage";
import { isKnownPageType } from "@/lib/typedPages";
import { searchParamString } from "@/lib/uc";

export const Route = createFileRoute("/_authed/search")({
  validateSearch: parseSearchParams,
  beforeLoad: ({ location }) => {
    const rawSearch = location.search as Record<string, unknown>;
    const rawType = rawSearch.pageType;
    const pageType = searchParamString(rawType);
    if (rawType !== undefined && (!pageType || !isKnownPageType(pageType))) {
      throw redirect({
        to: "/search",
        search: {
          ...rawSearch,
          ...parseSearchParams(rawSearch),
          pageType: undefined,
        },
        replace: true,
      });
    }
  },
  component: RouteComponent,
});

function RouteComponent() {
  const search = Route.useSearch();
  return <SearchPage search={search} />;
}
