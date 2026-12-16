import { Link } from "@tanstack/react-router";
import { Layers } from "lucide-react";
import { useGetDomain, useListDomainAssets } from "@/hooks/domains";
import { useListPages } from "@/hooks/pages";
import { useClassNames } from "@/hooks/pageModel";
import { formatRfc3339, searchParamString } from "@/lib/uc";
import { pageStateLabel } from "@/lib/pageState";
import {
  isKnownPageType,
  pageContextLabel,
  pageTypeLabel,
} from "@/lib/typedPages";
import EntityHeader from "@/components/EntityHeader";
import DomainAssets from "@/components/DomainAssets";
import PageTypeFilter from "@/components/PageTypeFilter";
import { Button } from "@/components/ui/button";
import { QueryState } from "@/components/QueryState";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";

type DomainTab = "assets" | "pages";
export type DomainSearch = { tab?: DomainTab; pageType?: string };

export function parseDomainSearch(raw: Record<string, unknown>): DomainSearch {
  const tab = searchParamString(raw.tab);
  const pageType = searchParamString(raw.pageType);
  return {
    tab: tab === "assets" || tab === "pages" ? tab : undefined,
    pageType: pageType && isKnownPageType(pageType) ? pageType : undefined,
  };
}

// The route carries the bare domain ID; the knowledge filters take the
// resource name, domains/{domain_id}.
export default function DomainDetails({
  domainId,
  search,
  onSearchChange,
}: {
  domainId: string;
  search: DomainSearch;
  onSearchChange: (search: DomainSearch) => void;
}) {
  const domainName = `domains/${domainId}`;
  const domain = useGetDomain(domainId);
  const assets = useListDomainAssets(domainId);
  // The unfiltered list keeps the tab count and the All view. A type filter
  // only changes the rows of this tab.
  const pages = useListPages({ domain: domainName });
  const { pageType } = search;
  const typedPages = useListPages(
    { domain: domainName, pageType },
    pageType !== undefined,
  );
  const visiblePages = pageType === undefined ? pages : typedPages;
  // Class names for the context beside property and relationship names.
  const classNames = useClassNames();

  // Counts are shown only once a list has loaded, so a tab never reads 0
  // while its data is still on the way.
  const count = (label: string, n?: number) =>
    n === undefined ? label : `${label} (${n})`;

  return (
    <div>
      <EntityHeader
        name={domainId}
        root={{ label: "Domains", to: "/domains" }}
        Icon={Layers}
        tagKey={domain.data?.tagKey}
        actions={
          domain.data && (
            <>
              <Button asChild variant="outline" size="sm">
                <Link to="/domains/$domain/graph" params={{ domain: domainId }}>
                  Graph
                </Link>
              </Button>
            </>
          )
        }
      />
      <div className="p-6">
        <QueryState
          isLoading={domain.isLoading}
          error={domain.error}
          onRetry={domain.refetch}
        >
          <Tabs
            value={search.tab ?? "assets"}
            onValueChange={(tab) =>
              onSearchChange(parseDomainSearch({ ...search, tab }))
            }
          >
            <TabsList>
              <TabsTrigger value="assets">
                {count("Assets", assets.data?.length)}
              </TabsTrigger>
              <TabsTrigger value="pages">
                {count("Pages", pages.data?.pages.length)}
              </TabsTrigger>
            </TabsList>

            <TabsContent value="assets">
              <QueryState
                isLoading={assets.isLoading}
                error={assets.error}
                onRetry={assets.refetch}
              >
                <DomainAssets assets={assets.data ?? []} />
              </QueryState>
            </TabsContent>

            <TabsContent value="pages">
              <div className="space-y-4">
                <PageTypeFilter
                  value={pageType}
                  onChange={(pageType) =>
                    onSearchChange(parseDomainSearch({ ...search, pageType }))
                  }
                />
                <QueryState
                  isLoading={visiblePages.isLoading}
                  error={visiblePages.error}
                  onRetry={visiblePages.refetch}
                >
                  {(visiblePages.data?.pages ?? []).length === 0 ? (
                    <p className="text-sm text-muted-foreground">No pages.</p>
                  ) : (
                    <Table className="table-fixed">
                      <TableHeader>
                        <TableRow>
                          <TableHead className="w-1/2 whitespace-normal">
                            Name
                          </TableHead>
                          <TableHead className="w-[15%] whitespace-normal">
                            Type
                          </TableHead>
                          <TableHead className="w-[15%] whitespace-normal">
                            State
                          </TableHead>
                          <TableHead className="w-1/5 whitespace-normal">
                            Updated
                          </TableHead>
                        </TableRow>
                      </TableHeader>
                      <TableBody>
                        {(visiblePages.data?.pages ?? []).map((page) => {
                          const context = pageContextLabel(page, classNames);
                          return (
                            <TableRow key={page.name}>
                              <TableCell className="min-w-0 whitespace-normal [overflow-wrap:anywhere]">
                                <Link
                                  to="/pages/$page"
                                  params={{
                                    page: page.name.slice("pages/".length),
                                  }}
                                  className="font-medium hover:underline"
                                >
                                  {page.displayName}
                                  {context && (
                                    <span className="text-muted-foreground">
                                      {context}
                                    </span>
                                  )}
                                </Link>
                              </TableCell>
                              <TableCell className="min-w-0 whitespace-normal [overflow-wrap:anywhere]">
                                {pageTypeLabel(page.pageType)}
                              </TableCell>
                              <TableCell className="min-w-0 whitespace-normal [overflow-wrap:anywhere]">
                                {pageStateLabel(page.state)}
                              </TableCell>
                              <TableCell className="min-w-0 whitespace-normal [overflow-wrap:anywhere]">
                                {formatRfc3339(page.updateTime)}
                              </TableCell>
                            </TableRow>
                          );
                        })}
                      </TableBody>
                    </Table>
                  )}
                </QueryState>
              </div>
            </TabsContent>
          </Tabs>
        </QueryState>
      </div>
    </div>
  );
}
