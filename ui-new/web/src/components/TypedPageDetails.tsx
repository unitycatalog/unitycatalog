import { useId, useRef, type ReactNode } from "react";
import { Link } from "@tanstack/react-router";
import type { Page } from "@/gen/uc/v1/page_pb";
import { useGetPage, useListPageAssetLinks } from "@/hooks/pages";
import { toAssetLink } from "@/hooks/pageModel";
import {
  DATA_MAPPING_CATEGORY,
  mappingColumnLabel,
  cardinalityLabel,
  datatypeLabel,
  isKnownPageType,
  pageIdOf,
  pageTypeLabel,
} from "@/lib/typedPages";
import AssetLinkList from "@/components/AssetLinkList";
import ClassMappingsEditor from "@/components/ClassMappingsEditor";
import { QueryState } from "@/components/QueryState";

// TypedPageDetails lists a page's type, domain and owners, then the fields of
// its type. A class lists the tables it is grounded to, and when
// `canEditPage` it edits them. Axioms are shown as plain text and never executed.
// While `pending`, the structure stays mounted but every value reads "Loading…",
// so cached values from before a refetch are never shown. A focused control
// keeps its element, and its destination is inert until the read settles.
export default function TypedPageDetails({
  page,
  onPreview,
  pending = false,
  canEditPage = false,
}: {
  page: Page;
  onPreview: (pageId: string) => void;
  pending?: boolean;
  canEditPage?: boolean;
}) {
  const headingId = useId();
  const domainId = page.domain.replace(/^domains\//, "");
  const type = page.pageType;
  const shown = (value: ReactNode) => (pending ? "Loading…" : value);
  return (
    <>
      <section
        aria-labelledby={headingId}
        className="min-w-0 max-w-full space-y-2"
      >
        <h2 id={headingId} className="text-sm font-semibold">
          Details
        </h2>
        <dl className="grid min-w-0 max-w-full grid-cols-[8rem_minmax(0,1fr)] gap-x-6 gap-y-3 text-sm [&>dd]:min-w-0 [&>dd]:max-w-full [&>dd]:[overflow-wrap:anywhere]">
          <dt className="text-muted-foreground">Type</dt>
          <dd>{shown(pageTypeLabel(page.pageType))}</dd>
          <dt className="text-muted-foreground">Domain</dt>
          <dd>
            <Link
              to="/domains/$domain"
              params={{ domain: domainId }}
              disabled={pending}
              className="min-w-0 max-w-full [overflow-wrap:anywhere] hover:underline"
            >
              {shown(domainId)}
            </Link>
          </dd>
          <dt className="text-muted-foreground">Owner</dt>
          <dd className="[overflow-wrap:anywhere]">
            {shown(page.ownerIds.join(", ") || "—")}
          </dd>
          {page.pageType === "CLASS" && (
            <>
              <dt className="text-muted-foreground">Data mappings</dt>
              <dd>
                {canEditPage ? (
                  <ClassMappingsEditor page={page} />
                ) : (
                  <DataMappings
                    pageId={pageIdOf(page.name)}
                    pending={pending}
                  />
                )}
              </dd>
            </>
          )}
          {page.pageType === "PROPERTY" && (
            <PropertyFields
              page={page}
              onPreview={onPreview}
              pending={pending}
            />
          )}
          {page.pageType === "RELATIONSHIP" && (
            <>
              <dt className="text-muted-foreground">Origin</dt>
              <dd>
                <ClassReference
                  name={page.origin ?? ""}
                  onPreview={onPreview}
                  pending={pending}
                />
              </dd>
              <dt className="text-muted-foreground">Destination</dt>
              <dd>
                <ClassReference
                  name={page.destination ?? ""}
                  onPreview={onPreview}
                  pending={pending}
                />
              </dd>
              <dt className="text-muted-foreground">Cardinality</dt>
              <dd>{shown(cardinalityLabel(page.cardinality) || "—")}</dd>
            </>
          )}
        </dl>
        {!pending && !isKnownPageType(type) && (
          <p className="text-sm text-muted-foreground">
            This version cannot edit the model of this page type.
          </p>
        )}
      </section>
      {page.pageType === "RELATIONSHIP" &&
        (page.axioms ? (
          <details open className="min-w-0 max-w-full text-sm">
            <summary className="cursor-pointer font-semibold">
              <h2 className="inline">Axioms</h2>
            </summary>
            <pre className="mt-2 max-h-64 min-w-0 max-w-full overflow-auto whitespace-pre-wrap [overflow-wrap:anywhere] rounded-md bg-muted p-3 text-xs">
              {shown(page.axioms)}
            </pre>
          </details>
        ) : (
          <section className="min-w-0 max-w-full space-y-2 text-sm">
            <h2 className="font-semibold">Axioms</h2>
            <p>{shown("—")}</p>
          </section>
        ))}
      <section className="min-w-0 max-w-full space-y-2">
        <h2 className="text-sm font-semibold">Synonyms</h2>
        <p className="min-w-0 max-w-full [overflow-wrap:anywhere] text-sm">
          {shown(page.synonyms.join(", ") || "—")}
        </p>
      </section>
    </>
  );
}

function PropertyFields({
  page,
  onPreview,
  pending,
}: {
  page: Page;
  onPreview: (pageId: string) => void;
  pending: boolean;
}) {
  const mapping = page.dataMapping;
  return (
    <>
      <dt className="text-muted-foreground">Datatype</dt>
      <dd>{pending ? "Loading…" : datatypeLabel(page.datatype) || "—"}</dd>
      <dt className="text-muted-foreground">Applies to</dt>
      <dd>
        <ClassReference
          name={page.appliesTo ?? ""}
          required={!!page.datatype}
          onPreview={onPreview}
          pending={pending}
        />
      </dd>
      <dt className="text-muted-foreground">Data mapping</dt>
      <dd>
        {mapping?.assetId ? (
          <AssetLinkList
            links={[
              toAssetLink({
                category: DATA_MAPPING_CATEGORY,
                assetType: mapping.assetType,
                assetId: mapping.assetId,
              }),
            ]}
            showCategoryLabel={false}
            pending={pending}
          />
        ) : pending ? (
          "Loading…"
        ) : (
          "—"
        )}
      </dd>
      <dt className="text-muted-foreground">Column mapping</dt>
      <dd>{pending ? "Loading…" : mappingColumnLabel(page)}</dd>
    </>
  );
}

// ClassReference names a class by its readable label, with a preview and a
// link to its full page. One button is the reference's focusable element at
// every stage: it reads "Loading…" while a read is pending, and "Unavailable
// class" when the class cannot be read, with no preview and no link. While
// pending the link keeps its element with no target, so a stale page link is
// never followed.
function ClassReference({
  name,
  onPreview,
  pending: parentPending = false,
  required = true,
}: {
  name: string;
  onPreview: (pageId: string) => void;
  pending?: boolean;
  required?: boolean;
}) {
  const id = pageIdOf(name);
  const wasPresent = useRef(false);
  if (id) wasPresent.current = true;
  const read = useGetPage(id);
  if (!id && !required && !wasPresent.current) return "—";
  const pending =
    parentPending || (!!id && (read.isLoading || read.isFetching));
  const unavailable = !pending && (!id || !!read.error || !read.data);
  const label = pending
    ? "Loading…"
    : unavailable
      ? "Unavailable class"
      : read.data?.displayName || id;
  return (
    <span className="flex min-w-0 max-w-full flex-wrap items-start gap-x-3 gap-y-1">
      <button
        type="button"
        className="min-w-0 max-w-full whitespace-normal [overflow-wrap:anywhere] text-left font-medium hover:underline"
        onClick={pending || unavailable ? undefined : () => onPreview(id)}
      >
        {label}
      </button>
      {!unavailable && (
        <Link
          to="/pages/$page"
          params={{ page: id }}
          disabled={pending}
          className="text-muted-foreground hover:underline"
        >
          Full page
        </Link>
      )}
    </span>
  );
}

function DataMappings({
  pageId,
  pending,
}: {
  pageId: string;
  pending: boolean;
}) {
  const mappings = useListPageAssetLinks(pageId, DATA_MAPPING_CATEGORY);
  if (pending) return "Loading…";
  return (
    <QueryState
      className="space-y-2"
      isLoading={mappings.isLoading}
      error={mappings.error}
      onRetry={mappings.refetch}
    >
      <AssetLinkList
        links={(mappings.data?.assetLinks ?? []).map((link) =>
          toAssetLink({ ...link, category: DATA_MAPPING_CATEGORY }),
        )}
        showCategoryLabel={false}
      />
    </QueryState>
  );
}
