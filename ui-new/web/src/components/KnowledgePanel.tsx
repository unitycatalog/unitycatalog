import { useCallback, useEffect, useState } from "react";
import { Link } from "@tanstack/react-router";
import { PageState } from "@/gen/uc/v1/page_pb";
import { useClassNames } from "@/hooks/pageModel";
import {
  useListAllPageAssetLinksPartial,
  useListPages,
  type PageLinkEntry,
} from "@/hooks/pages";
import { pageContextLabel, pageIdOf, pageTypeLabel } from "@/lib/typedPages";
import { QueryState } from "@/components/QueryState";
import { Button } from "@/components/ui/button";
import { describeError } from "@/lib/errors";

const tableCategories = ["SOURCE", "RELATED_ASSETS", "DATA_MAPPING"] as const;
const pageLinkBatchSize = 10;

type PageLinkFailure = { pageId: string; category: string; error: Error };
type PageLinkBatchData = {
  links: PageLinkEntry[];
  failures: PageLinkFailure[];
};
type CheckedPageLinkBatch = { pageIds: string[]; data: PageLinkBatchData };

// The API has no reverse asset filter. Check bounded batches so the table view
// can show verified matches without reading every page's links up front.
export default function KnowledgePanel({ fullName }: { fullName: string }) {
  const pages = useListPages({ state: PageState.PUBLISHED });
  const allPages = pages.data?.pages ?? [];
  const pageIds = allPages.map((page) => pageIdOf(page.name));
  const pageIdSignature = JSON.stringify(pageIds);
  const [batchIndex, setBatchIndex] = useState(0);
  const [checkedBatches, setCheckedBatches] = useState<
    Record<string, CheckedPageLinkBatch>
  >({});

  useEffect(() => {
    setBatchIndex(0);
  }, [pageIdSignature]);

  const updateBatch = useCallback(
    (batchPageIds: string[], data: PageLinkBatchData) => {
      const key = `${pageIdSignature}:${JSON.stringify(batchPageIds)}`;
      setCheckedBatches((previous) =>
        previous[key]?.data === data
          ? previous
          : { ...previous, [key]: { pageIds: batchPageIds, data } },
      );
    },
    [pageIdSignature],
  );
  const checkedBatchPrefix = `${pageIdSignature}:`;
  const currentCheckedBatches = Object.fromEntries(
    Object.entries(checkedBatches).filter(([key]) =>
      key.startsWith(checkedBatchPrefix),
    ),
  );

  const batches = Array.from(
    {
      length: Math.min(
        batchIndex + 1,
        Math.ceil(pageIds.length / pageLinkBatchSize),
      ),
    },
    (_, index) =>
      pageIds.slice(index * pageLinkBatchSize, (index + 1) * pageLinkBatchSize),
  );
  const checkedResults = currentCheckedBatches;
  const checkedPageIds = new Set(
    Object.values(checkedResults).flatMap((batch) => batch.pageIds),
  );
  const checkedPageCount = checkedPageIds.size;
  const links = Object.values(checkedResults).flatMap(
    (batch) => batch.data.links,
  );
  const linkedIds = new Set(
    links
      .filter(
        (link) =>
          link.assetType === "ASSET_TYPE_UC_TABLE" && link.assetId === fullName,
      )
      .map((link) => link.pageId),
  );
  const matches = allPages.filter(
    (page) =>
      checkedPageIds.has(pageIdOf(page.name)) &&
      linkedIds.has(pageIdOf(page.name)),
  );
  const classNames = useClassNames(
    matches.some(
      (page) =>
        page.pageType === "PROPERTY" || page.pageType === "RELATIONSHIP",
    ),
  );
  const currentBatchLimit = Math.min(
    (batchIndex + 1) * pageLinkBatchSize,
    pageIds.length,
  );

  return (
    <section className="space-y-3">
      <h2 className="text-sm font-semibold">Pages</h2>
      <QueryState
        isLoading={pages.isLoading}
        error={pages.error}
        onRetry={pages.refetch}
      >
        {pageIds.length === 0 ? (
          <p className="text-sm text-muted-foreground">No pages.</p>
        ) : (
          <div className="space-y-3">
            <p role="status" className="text-sm text-muted-foreground">
              Checked {checkedPageCount} of {pageIds.length} published pages.
            </p>
            {batches.map((batchPageIds, index) => (
              <PageLinkBatch
                key={JSON.stringify(batchPageIds)}
                pageIds={batchPageIds}
                rangeStart={index * pageLinkBatchSize + 1}
                rangeEnd={index * pageLinkBatchSize + batchPageIds.length}
                onData={updateBatch}
              />
            ))}
            {matches.length ? (
              <ul className="space-y-3">
                {matches.map((page) => (
                  <li key={page.name} className="border-b pb-3">
                    <Link
                      to="/pages/$page"
                      params={{ page: pageIdOf(page.name) }}
                      className="font-medium hover:underline [overflow-wrap:anywhere]"
                    >
                      {page.displayName}
                      {pageContextLabel(page, classNames)}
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
            ) : checkedPageCount > 0 ? (
              <p className="text-sm text-muted-foreground">
                {checkedPageCount < pageIds.length
                  ? `No matching pages among ${checkedPageCount} checked.`
                  : "No pages."}
              </p>
            ) : null}
            {checkedPageCount >= currentBatchLimit &&
              checkedPageCount < pageIds.length && (
                <Button
                  type="button"
                  variant="outline"
                  onClick={() => setBatchIndex((index) => index + 1)}
                >
                  Check more pages
                </Button>
              )}
          </div>
        )}
      </QueryState>
    </section>
  );
}

function PageLinkBatch({
  pageIds,
  rangeStart,
  rangeEnd,
  onData,
}: {
  pageIds: string[];
  rangeStart: number;
  rangeEnd: number;
  onData: (pageIds: string[], data: PageLinkBatchData) => void;
}) {
  const links = useListAllPageAssetLinksPartial(pageIds, tableCategories);
  const pageIdKey = JSON.stringify(pageIds);
  useEffect(() => {
    if (links.data) onData(pageIds, links.data);
  }, [links.data, pageIdKey, onData]);

  return (
    <div className="space-y-2">
      {links.isLoading && (
        <p role="status" className="text-sm text-muted-foreground">
          Checking published pages {rangeStart}–{rangeEnd}…
        </p>
      )}
      {links.error && (
        <div role="alert" className="rounded-md bg-destructive/10 p-3 text-sm">
          <p>{describeError(links.error)}</p>
          <Button
            type="button"
            variant="outline"
            size="sm"
            onClick={() => void links.refetch()}
          >
            Try again
          </Button>
        </div>
      )}
      {links.data?.failures.map((failure) => (
        <div
          key={`${failure.pageId}:${failure.category}`}
          role="alert"
          className="rounded-md bg-destructive/10 p-3 text-sm text-destructive"
        >
          <p>
            Could not load {failure.category} links for {failure.pageId}:{" "}
            {describeError(failure.error)}
          </p>
          <Button
            type="button"
            variant="outline"
            size="sm"
            aria-label={`Retry ${failure.category} links for ${failure.pageId}`}
            onClick={() => links.retryFailure(failure)}
            disabled={links.isRetrying}
          >
            Try again
          </Button>
        </div>
      ))}
    </div>
  );
}
