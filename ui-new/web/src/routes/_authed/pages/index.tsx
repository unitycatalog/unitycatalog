import { createFileRoute, redirect } from "@tanstack/react-router";
import PagesList, { parsePageSearch } from "@/pages/PagesList";
import { isKnownPageType } from "@/lib/typedPages";
import { searchParamString } from "@/lib/uc";

export const Route = createFileRoute("/_authed/pages/")({
  validateSearch: parsePageSearch,
  beforeLoad: ({ location }) => {
    const rawSearch = location.search as Record<string, unknown>;
    const rawType = rawSearch.pageType;
    const pageType = searchParamString(rawType);
    if (rawType !== undefined && (!pageType || !isKnownPageType(pageType))) {
      throw redirect({
        to: "/pages",
        search: {
          ...rawSearch,
          ...parsePageSearch(rawSearch),
          pageType: undefined,
        },
        replace: true,
      });
    }
  },
  component: RouteComponent,
});

function RouteComponent() {
  const { state, pageType } = Route.useSearch();
  return <PagesList state={state} pageType={pageType} />;
}
