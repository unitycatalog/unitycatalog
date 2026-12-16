import { createFileRoute, redirect, useNavigate } from "@tanstack/react-router";
import DomainDetails, { parseDomainSearch } from "@/pages/DomainDetails";

export const Route = createFileRoute("/_authed/domains/$domain")({
  validateSearch: parseDomainSearch,
  beforeLoad: ({ location, params }) => {
    const rawSearch = location.search as Record<string, unknown>;
    const search = parseDomainSearch(rawSearch);
    const invalidTab = rawSearch.tab !== undefined && search.tab === undefined;
    const invalidPageType =
      rawSearch.pageType !== undefined && search.pageType === undefined;
    if (invalidTab || invalidPageType) {
      throw redirect({
        to: "/domains/$domain",
        params: { domain: params.domain },
        search: { ...rawSearch, ...search },
        replace: true,
      });
    }
  },
  component: RouteComponent,
});

function RouteComponent() {
  const { domain } = Route.useParams();
  const search = Route.useSearch();
  const navigate = useNavigate();
  return (
    <DomainDetails
      domainId={domain}
      search={search}
      onSearchChange={(search) =>
        navigate({ to: "/domains/$domain", params: { domain }, search })
      }
    />
  );
}
