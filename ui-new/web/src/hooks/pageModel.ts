import { create } from "@bufbuild/protobuf";
import type { Page, PageSummary } from "@/gen/uc/v1/page_pb";
import { AssetLinkSchema, type AssetLink } from "@/gen/uc/v1/snippet_pb";
import { useListAllPageAssetLinks, useListPages } from "@/hooks/pages";
import {
  CLASS_RELATION_CATEGORIES,
  RELATIONSHIP_RELATION_CATEGORIES,
  pageIdOf,
} from "@/lib/typedPages";

// SectionQuery is the read one page section renders: its data once loaded,
// and its own loading, error and retry state.
export type SectionQuery<T> = {
  data?: T;
  isLoading: boolean;
  error: Error | null;
  refetch: () => void;
};

type PagesRead = {
  data?: { pages: PageSummary[] };
  isLoading: boolean;
  error: Error | null;
  refetch: () => unknown;
};

// useClassModel reads a class's typed neighbourhood: the PROPERTY pages that
// apply to it and the RELATIONSHIP pages it is the origin or the destination
// of. Each read drains every page and carries no domain or state filter, so
// the server's permission filtering decides what is listed.
export function useClassModel(className: string) {
  const enabled = className !== "";
  return {
    properties: useListPages(
      { pageType: "PROPERTY", appliesTo: className },
      enabled,
    ),
    outgoing: useListPages(
      { pageType: "RELATIONSHIP", origin: className },
      enabled,
    ),
    incoming: useListPages(
      { pageType: "RELATIONSHIP", destination: className },
      enabled,
    ),
  };
}

// useClassNames maps every readable CLASS page's resource name (pages/{id}) to
// its display name. It reads the same fully paged class list the reverse-link
// scan reads, so both share one query key and cache entry — no second listing
// and no GetPage per row. While the list is loading or failed the map is
// undefined, and callers show the name alone.
export function useClassNames(enabled = true): Map<string, string> | undefined {
  const classes = useListPages({ pageType: "CLASS" }, enabled);
  if (classes.error || classes.isLoading || !classes.data) return undefined;
  const names = new Map<string, string>();
  for (const page of classes.data.pages) {
    names.set(page.name, page.displayName || pageIdOf(page.name));
  }
  return names;
}

// mergeRelationshipReads combines a class's outgoing and incoming relationship
// reads. A relationship readable from both ends is listed once. Its own origin
// and destination give its direction on either class's screen. A direction that
// failed contributes no rows and reports its error; the other direction's rows
// stay visible. A retry re-reads only the failed direction.
export function mergeRelationshipReads(
  outgoing: PagesRead,
  incoming: PagesRead,
): SectionQuery<PageSummary[]> {
  const rows = [confirmedPages(outgoing), confirmedPages(incoming)];
  return {
    data: rows.some((pages) => pages !== undefined)
      ? uniqueByName(rows.flatMap((pages) => pages ?? []))
      : undefined,
    isLoading: outgoing.isLoading || incoming.isLoading,
    error: outgoing.error ?? incoming.error,
    refetch: () => {
      if (outgoing.error) void outgoing.refetch();
      if (incoming.error) void incoming.refetch();
    },
  };
}

// confirmedPages are the rows of a read that has not failed. A failed read may
// hold rows from before the failure, so it shows none.
function confirmedPages(read: PagesRead): PageSummary[] | undefined {
  return read.error ? undefined : read.data?.pages;
}

function uniqueByName(pages: PageSummary[]): PageSummary[] {
  const byName = new Map<string, PageSummary>();
  for (const page of pages) {
    if (!byName.has(page.name)) byName.set(page.name, page);
  }
  return [...byName.values()];
}

// PageRelationLink is a precanned link between two classes, with the bare IDs
// of its source and target. linkName is the link's own name.
export type PageRelationLink = {
  category: string;
  sourceId: string;
  targetId: string;
  linkName: string;
};

// scanCategories are the precanned categories a page's reverse-link scan reads
// from its peers, which are the pages of the same type. A page of another type
// makes no scan.
function scanCategories(pageType?: string): readonly string[] | undefined {
  if (pageType === "CLASS") return CLASS_RELATION_CATEGORIES;
  if (pageType === "RELATIONSHIP") return RELATIONSHIP_RELATION_CATEGORIES;
  return undefined;
}

// usePageRelationLinks returns the precanned links that touch this page, in
// either direction, between pages of its own type. The server has no
// reverse-link filter, so the read lists every readable peer and drains its
// links, keeping only the links whose source or target is this page. An
// incoming link is therefore shown here without writing anything back to the
// other page. Scan cost: each view of a class page makes one class list, then
// drains the three category links of every class, six requests in flight at
// most. A relationship page drains two categories for every relationship.
export function usePageRelationLinks(
  page: Page,
): SectionQuery<PageRelationLink[]> {
  const categories = scanCategories(page.pageType);
  const peers = useListPages(
    { pageType: page.pageType },
    categories !== undefined,
  );
  const peerIds = (peers.data?.pages ?? []).map((item) => pageIdOf(item.name));
  const links = useListAllPageAssetLinks(
    categories ? peerIds : [],
    categories ?? [],
  );
  const pageId = pageIdOf(page.name);
  const isLoading = peers.isLoading || links.isLoading;
  const error = peers.error ?? links.error;
  const data =
    isLoading || error
      ? undefined
      : (links.data ?? [])
          .filter(
            (link) =>
              pageIdOf(link.pageId) === pageId ||
              pageIdOf(link.assetId) === pageId,
          )
          .map((link) => ({
            category: link.category,
            sourceId: pageIdOf(link.pageId),
            targetId: pageIdOf(link.assetId),
            linkName: link.name,
          }));
  return {
    data,
    isLoading,
    error,
    refetch: () => {
      void peers.refetch();
      void links.refetch();
    },
  };
}

// toAssetLink maps a page's asset-link row to the AssetLink the shared asset
// list renders.
export function toAssetLink(link: {
  category: string;
  assetType: string;
  assetId: string;
  assetScopeId?: string;
}): AssetLink {
  return create(AssetLinkSchema, {
    category: link.category,
    assetType: link.assetType,
    assetId: link.assetId,
    assetScopeId: link.assetScopeId ?? "",
  });
}
