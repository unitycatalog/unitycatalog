import type { FormEvent } from "react";
import { Link, useNavigate } from "@tanstack/react-router";
import { PageState } from "@/gen/uc/v1/page_pb";
import { useListPages } from "@/hooks/pages";
import { useListDomains } from "@/hooks/domains";
import { useClassNames } from "@/hooks/pageModel";
import { searchParamString } from "@/lib/uc";
import {
  isKnownPageType,
  pageContextLabel,
  pageTypeLabel,
} from "@/lib/typedPages";
import PageTypeFilter from "@/components/PageTypeFilter";
import FormField from "@/components/FormField";
import { QueryState } from "@/components/QueryState";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";

export type SearchParams = {
  q?: string;
  domain?: string;
  state?: "DRAFT" | "PUBLISHED";
  pageType?: string;
};

export function parseSearchParams(raw: Record<string, unknown>): SearchParams {
  const q = searchParamString(raw.q);
  const domain = searchParamString(raw.domain);
  const state = searchParamString(raw.state);
  const pageType = searchParamString(raw.pageType);
  return {
    ...(q && { q }),
    ...(domain && { domain }),
    ...((state === "DRAFT" || state === "PUBLISHED") && { state }),
    ...(pageType && isKnownPageType(pageType) && { pageType }),
  };
}

export default function SearchPage({ search }: { search: SearchParams }) {
  const navigate = useNavigate();
  const domains = useListDomains();
  const pages = useListPages({
    domain: search.domain,
    state:
      search.state === "DRAFT"
        ? PageState.DRAFT
        : search.state === "PUBLISHED"
          ? PageState.PUBLISHED
          : undefined,
    pageType: search.pageType,
  });
  const query = (search.q ?? "").trim().toLocaleLowerCase();
  const matches = (pages.data?.pages ?? []).filter((page) =>
    [page.displayName, page.description, ...page.synonyms].some((text) =>
      text.toLocaleLowerCase().includes(query),
    ),
  );
  const classNames = useClassNames(
    matches.some(
      (page) =>
        page.pageType === "PROPERTY" || page.pageType === "RELATIONSHIP",
    ),
  );
  const apply = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    const data = new FormData(event.currentTarget);
    navigate({
      to: "/search",
      search: parseSearchParams({
        ...search,
        q: data.get("q"),
        domain:
          domains.isLoading || domains.error
            ? search.domain
            : data.get("domain") === "__all__"
              ? undefined
              : data.get("domain"),
        state: data.get("state"),
      }),
    });
  };

  return (
    <div className="space-y-4 p-6">
      <h1 className="text-lg font-semibold">Search pages</h1>
      <PageTypeFilter
        value={search.pageType}
        onChange={(pageType) =>
          navigate({
            to: "/search",
            search: parseSearchParams({ ...search, pageType }),
          })
        }
      />
      <form
        key={`${search.q ?? ""}\u0000${search.domain ?? ""}\u0000${search.state ?? ""}`}
        onSubmit={apply}
        className="grid grid-cols-1 gap-3 sm:grid-cols-[2fr_1fr_1fr_auto] sm:items-end"
      >
        <FormField id="search-query" label="Query">
          <Input
            id="search-query"
            name="q"
            defaultValue={search.q ?? ""}
            placeholder="Search pages"
          />
        </FormField>
        <FormField id="search-domain" label="Domain">
          <Select
            name="domain"
            defaultValue={search.domain ?? "__all__"}
            disabled={domains.isLoading || !!domains.error}
          >
            <SelectTrigger
              id="search-domain"
              aria-label="Domain"
              className="w-full"
            >
              <SelectValue placeholder="All domains" />
            </SelectTrigger>
            <SelectContent>
              <SelectItem value="__all__">All domains</SelectItem>
              {search.domain &&
                !(domains.data?.domains ?? []).some(
                  (domain) => domain.name === search.domain,
                ) && (
                  <SelectItem value={search.domain}>{search.domain}</SelectItem>
                )}
              {(domains.data?.domains ?? []).map((domain) => (
                <SelectItem key={domain.name} value={domain.name}>
                  {domain.domainId || domain.name}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
          {domains.error && (
            <p className="text-sm text-destructive">Could not load domains.</p>
          )}
        </FormField>
        <FormField id="search-state" label="State">
          <select
            id="search-state"
            name="state"
            defaultValue={search.state ?? ""}
            className="h-9 rounded-md border bg-background px-3 text-sm"
          >
            <option value="">All</option>
            <option value="DRAFT">Draft</option>
            <option value="PUBLISHED">Published</option>
          </select>
        </FormField>
        <Button type="submit">Search</Button>
      </form>
      <QueryState
        isLoading={pages.isLoading}
        error={pages.error}
        onRetry={pages.refetch}
      >
        {matches.length === 0 ? (
          <p className="text-sm text-muted-foreground">No results.</p>
        ) : (
          <ul className="space-y-3">
            {matches.map((page) => (
              <li key={page.name} className="border-b pb-3">
                <Link
                  to="/pages/$page"
                  params={{ page: page.name.split("/").pop() ?? "" }}
                  className="font-medium hover:underline [overflow-wrap:anywhere]"
                >
                  {page.displayName}
                  {pageContextLabel(page, classNames) && (
                    <span className="text-muted-foreground">
                      {pageContextLabel(page, classNames)}
                    </span>
                  )}
                </Link>
                <span className="ml-2 text-sm text-muted-foreground">
                  {pageTypeLabel(page.pageType)}
                </span>
                {page.domain && (
                  <span
                    role="group"
                    aria-label={`Domain: ${page.domain.replace(/^domains\//, "")}`}
                    className="ml-2 text-sm text-muted-foreground [overflow-wrap:anywhere]"
                  >
                    · {page.domain.replace(/^domains\//, "")}
                  </span>
                )}
                {page.description && (
                  <p className="text-sm text-muted-foreground [overflow-wrap:anywhere]">
                    {page.description}
                  </p>
                )}
              </li>
            ))}
          </ul>
        )}
      </QueryState>
    </div>
  );
}
