import { useState, type ReactNode, type RefObject } from "react";
import { Link } from "@tanstack/react-router";
import type { Page, PageSummary } from "@/gen/uc/v1/page_pb";
import {
  useDeletePageAssetLink,
  useGetPage,
  useListPageAssetLinks,
} from "@/hooks/pages";
import {
  usePageRelationLinks,
  toAssetLink,
  type PageRelationLink,
  type SectionQuery,
} from "@/hooks/pageModel";
import { describeError } from "@/lib/errors";
import { pageIdOf, relationCategoryLabel } from "@/lib/typedPages";
import AssetLinkList from "@/components/AssetLinkList";
import PageRelationshipRowEditor from "@/components/PageRelationshipRowEditor";
import { QueryState } from "@/components/QueryState";
import { Button } from "@/components/ui/button";
import { Skeleton } from "@/components/ui/skeleton";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";

// PageRelationships is the Relationships box: typed relationships and
// precanned links in one table, then the Source and Related assets
// groups. Every row shows its actual origin → destination. A typed relationship
// is a page, so its row opens the page and never removes a link; a precanned
// link is removed through its stored source, and a refusal stays visible.
export default function PageRelationships({
  page,
  relationships,
  onPreview,
  onAdd,
  addRef,
  canEditPage = false,
  draftOpen = false,
  onDraftDone,
  onCreateRelationship,
}: {
  page: Page;
  relationships?: SectionQuery<PageSummary[]>;
  onPreview: (pageId: string) => void;
  onAdd?: () => void;
  addRef?: RefObject<HTMLButtonElement | null>;
  canEditPage?: boolean;
  draftOpen?: boolean;
  onDraftDone?: () => void;
  onCreateRelationship?: () => void;
}) {
  const precanned = usePageRelationLinks(page);
  const remove = useDeletePageAssetLink();
  const [removeError, setRemoveError] = useState("");
  const typedRows = relationships?.data ?? [];
  const linkRows = precanned.data ?? [];
  const pending = (relationships?.isLoading ?? false) || precanned.isLoading;
  const readErrors = [
    ...(relationships?.error
      ? [{ error: relationships.error, retry: relationships.refetch }]
      : []),
    ...(precanned.error
      ? [{ error: precanned.error, retry: precanned.refetch }]
      : []),
  ];
  const pageId = pageIdOf(page.name);
  const removeLink = async (link: PageRelationLink) => {
    setRemoveError("");
    try {
      await remove.mutateAsync({
        pageId: link.sourceId,
        category: link.category,
        linkId: lastSegment(link.linkName),
      });
    } catch (err) {
      setRemoveError(describeError(err, "Failed to remove relationship"));
    }
  };
  return (
    <section aria-labelledby="relationships-heading" className="space-y-4">
      <div className="flex items-center justify-between">
        <h2 id="relationships-heading" className="text-sm font-semibold">
          Relationships
        </h2>
        {onAdd && (
          <Button ref={addRef} variant="outline" size="sm" onClick={onAdd}>
            Add relationship
          </Button>
        )}
      </div>
      <div className="space-y-2">
        {readErrors.length > 0 && (
          <QueryState
            isLoading={false}
            error={readErrors[0].error}
            onRetry={() => readErrors.forEach((failed) => failed.retry())}
          >
            {null}
          </QueryState>
        )}
        {removeError && (
          <p role="alert" className="text-sm text-destructive">
            {removeError}
          </p>
        )}
        {(typedRows.length + linkRows.length > 0 ||
          (canEditPage && draftOpen && onDraftDone)) && (
          <Table className="table-fixed">
            <TableHeader>
              <TableRow>
                <TableHead>Relationship</TableHead>
                <TableHead>Relevant asset</TableHead>
                <TableHead>Direction</TableHead>
                <TableHead>Action</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {typedRows.map((relationship) => (
                <RelationshipRow
                  key={relationship.name}
                  page={page}
                  name={
                    <button
                      type="button"
                      className="text-left font-medium whitespace-normal [overflow-wrap:anywhere] underline underline-offset-2 focus-visible:rounded-sm focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                      onClick={() => onPreview(pageIdOf(relationship.name))}
                    >
                      {relationship.displayName || pageIdOf(relationship.name)}
                    </button>
                  }
                  originId={pageIdOf(relationship.origin ?? "")}
                  destinationId={pageIdOf(relationship.destination ?? "")}
                  onPreview={onPreview}
                  action={
                    <RelationshipAction
                      relationship={relationship}
                      duplicateName={typedRows.some(
                        (other) =>
                          other.name !== relationship.name &&
                          (other.displayName || pageIdOf(other.name)) ===
                            (relationship.displayName ||
                              pageIdOf(relationship.name)),
                      )}
                    />
                  }
                />
              ))}
              {linkRows.map((link) => (
                <RelationshipRow
                  key={linkKey(link)}
                  page={page}
                  name={relationCategoryLabel(link.category)}
                  originId={link.sourceId}
                  destinationId={link.targetId}
                  onPreview={onPreview}
                  action={
                    canEditPage ? (
                      <Button
                        type="button"
                        variant="outline"
                        size="sm"
                        onClick={() => void removeLink(link)}
                      >
                        Remove link
                      </Button>
                    ) : null
                  }
                />
              ))}
              {canEditPage && draftOpen && onDraftDone && (
                <TableRow>
                  <TableCell colSpan={4} className="whitespace-normal">
                    <PageRelationshipRowEditor
                      page={page}
                      onDone={onDraftDone}
                      onCreateRelationship={onCreateRelationship}
                    />
                  </TableCell>
                </TableRow>
              )}
            </TableBody>
          </Table>
        )}
        {pending && <Skeleton className="h-12 w-full" />}
        {!pending &&
          readErrors.length === 0 &&
          !(canEditPage && draftOpen && onDraftDone) &&
          typedRows.length + linkRows.length === 0 && (
            <p className="text-sm text-muted-foreground">No relationships.</p>
          )}
      </div>
      <AssetGroup pageId={pageId} category="SOURCE" title="Source" />
      <AssetGroup
        pageId={pageId}
        category="RELATED_ASSETS"
        title="Related assets"
      />
    </section>
  );
}

function linkKey(link: PageRelationLink): string {
  return `${link.category}:${link.sourceId}:${link.linkName}`;
}

// lastSegment is the link ID at the end of an asset-link resource name.
function lastSegment(name: string): string {
  return name.split("/").pop() ?? "";
}

// Relationship row actions open the editor.
function RelationshipAction({
  relationship,
  duplicateName,
}: {
  relationship: PageSummary;
  duplicateName: boolean;
}) {
  const id = pageIdOf(relationship.name);
  const label = "Edit relationship";
  const name = relationship.displayName || id;
  return (
    <Button asChild variant="outline" size="sm">
      <Link
        to="/pages/$page"
        params={{ page: id }}
        search={{ edit: true }}
        aria-label={`${label} ${name}${duplicateName ? ` (${id})` : ""}`}
      >
        {label}
      </Link>
    </Button>
  );
}

// RelationshipRow shows one relationship between this page and another class.
// The other endpoint's label comes from its own readable page; an unreadable
// endpoint is labelled generically, and a self-endpoint needs no read.
function RelationshipRow({
  page,
  name,
  originId,
  destinationId,
  onPreview,
  action,
}: {
  page: Page;
  name: ReactNode;
  originId: string;
  destinationId: string;
  onPreview: (pageId: string) => void;
  action: ReactNode;
}) {
  const currentId = pageIdOf(page.name);
  const currentLabel = page.displayName || currentId;
  const otherId = originId === currentId ? destinationId : originId;
  const other = useGetPage(otherId === currentId ? "" : otherId);
  const labelOf = (id: string): string => {
    if (id === currentId) return currentLabel;
    // A refetch after an invalidation may follow a cached label, so the label
    // waits for the refetch to settle.
    if (other.isLoading || other.isFetching) return "Loading…";
    if (other.error || !other.data) return "Unavailable page";
    return other.data.displayName || pageIdOf(other.data.name);
  };
  return (
    <TableRow>
      <TableCell className="whitespace-normal [overflow-wrap:anywhere]">
        {name}
      </TableCell>
      <TableCell className="whitespace-normal [overflow-wrap:anywhere]">
        <button
          type="button"
          className="text-left font-medium whitespace-normal text-primary underline underline-offset-4 [overflow-wrap:anywhere] hover:underline focus-visible:underline"
          onClick={() => onPreview(otherId)}
        >
          {labelOf(otherId)}
        </button>
      </TableCell>
      <TableCell className="whitespace-normal [overflow-wrap:anywhere]">
        {`${labelOf(originId)} → ${labelOf(destinationId)}`}
      </TableCell>
      <TableCell className="whitespace-normal [overflow-wrap:anywhere]">
        {action}
      </TableCell>
    </TableRow>
  );
}

// AssetGroup lists one of the page's asset-link categories under its heading.
function AssetGroup({
  pageId,
  category,
  title,
}: {
  pageId: string;
  category: string;
  title: string;
}) {
  const links = useListPageAssetLinks(pageId, category);
  return (
    <div className="space-y-2">
      <h3 className="text-sm font-semibold">{title}</h3>
      <QueryState
        className="space-y-2"
        isLoading={links.isLoading}
        error={links.error}
        onRetry={links.refetch}
      >
        <AssetLinkList
          links={(links.data?.assetLinks ?? []).map((link) =>
            toAssetLink({ ...link, category }),
          )}
          showCategoryLabel={category !== "SOURCE"}
        />
      </QueryState>
    </div>
  );
}
