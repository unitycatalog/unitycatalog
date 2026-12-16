import { useEffect, useRef, useState } from "react";
import { Link, useNavigate, useRouterState } from "@tanstack/react-router";
import { Code, ConnectError } from "@connectrpc/connect";
import { toast } from "sonner";
import { FileText } from "lucide-react";
import { PageState, type Page } from "@/gen/uc/v1/page_pb";
import { pageStateLabel } from "@/lib/pageState";
import {
  isCuratedPageType,
  pageToValues,
  pageCollisionMessage,
  pageIdOf,
  pageTypeLabel,
  updatePageInput,
} from "@/lib/typedPages";
import { describeError } from "@/lib/errors";
import { useGetPage, useUpdatePage, useDeletePage } from "@/hooks/pages";
import {
  mergeRelationshipReads,
  useClassModel,
  useClassNames,
} from "@/hooks/pageModel";
import EntityHeader from "@/components/EntityHeader";
import DescriptionCard from "@/components/DescriptionCard";
import DeleteAction from "@/components/DeleteAction";
import PageEditor from "@/components/PageEditor";
import ClassPageSections from "@/components/ClassPageSections";
import PagePreviewPanel from "@/components/PagePreviewPanel";
import PageRelationships from "@/components/PageRelationships";
import TypedPageCreatePanel from "@/components/TypedPageCreatePanel";
import TypedPageDetails from "@/components/TypedPageDetails";
import { QueryState } from "@/components/QueryState";
import { Button } from "@/components/ui/button";

// The search of a page route: edit=true opens the editor on load.
export function parsePageDetailsSearch(raw: Record<string, unknown>): {
  edit?: boolean;
} {
  return raw.edit === true || raw.edit === "true" ? { edit: true } : {};
}

export default function PageDetails({
  pageId,
  initialEditing = false,
}: {
  pageId: string;
  initialEditing?: boolean;
}) {
  const contentRef = useRef<HTMLDivElement>(null);
  const updateAlertRef = useRef<HTMLParagraphElement>(null);
  const navigate = useNavigate();
  const { data: page, isLoading, error, refetch } = useGetPage(pageId);
  const classNames = useClassNames(
    page?.pageType === "PROPERTY" || page?.pageType === "RELATIONSHIP",
  );
  const update = useUpdatePage();
  const remove = useDeletePage();
  // The page as it was when editing began. The save diffs against it, so a
  // refetch during the edit never turns into a clear the user did not make.
  const [editBase, setEditBase] = useState<Page>();
  const editing = editBase !== undefined;
  const [previewId, setPreviewId] = useState<string>();
  const [creating, setCreating] = useState<"PROPERTY" | "RELATIONSHIP">();
  const [draftOpen, setDraftOpen] = useState(false);
  // The Add relationship button stays mounted while its draft row closes, so
  // it is the stable element that focus returns to after a relationship.
  const addRelationshipRef = useRef<HTMLButtonElement>(null);
  const isPublished = page?.state === PageState.PUBLISHED;
  const canPublish = page?.state === PageState.DRAFT || isPublished;
  const canExtendClass = page?.pageType === "CLASS";
  // Edit and Save replace the focused control, so keyboard focus is handed
  // back explicitly: the editor's first field on Edit, the heading otherwise.
  const focusHeading = () =>
    contentRef.current?.querySelector<HTMLHeadingElement>("h1")?.focus();
  const startEditing = (current: Page) => {
    update.reset();
    setEditBase(current);
  };
  const stopEditing = () => {
    setEditBase(undefined);
    // Leave the edit route so a later Edit link from a preview can open it.
    if (initialEditing) {
      void navigate({
        to: "/pages/$page",
        params: { page: pageId },
        search: {},
        replace: true,
      });
    }
  };
  // A page route opened with edit=true starts editing once the page is read,
  // and only for a supported page type. The page is read
  // again on every refetch, so the effect keys on the flag and the page's
  // arrival, not on its identity.
  const pageLoaded = page !== undefined;
  useEffect(() => {
    if (!initialEditing || !page) return;
    if (isCuratedPageType(page.pageType)) startEditing(page);
  }, [initialEditing, pageLoaded]);
  useEffect(() => {
    if (!editing && update.error && !update.isPending) {
      updateAlertRef.current?.focus();
    }
  }, [editing, update.error, update.isPending]);
  // PageNew navigates here with a focusHeading flag after creating a page, so
  // the keyboard user lands on this heading instead of on <body>.
  const locationState = useRouterState({
    select: (state) => state.location.state as { focusHeading?: boolean },
  });
  useEffect(() => {
    if (locationState?.focusHeading) focusHeading();
    // Mount only: the flag is set by the navigation that opened the page.
  }, []);

  return (
    <div ref={contentRef}>
      <EntityHeader
        name={page ? page.displayName || pageId : "Page"}
        Icon={FileText}
        root={{ label: "Pages", to: "/pages" }}
        badges={
          page ? [pageTypeLabel(page.pageType), pageStateLabel(page.state)] : []
        }
      />
      <div className="space-y-6 p-6">
        <QueryState
          isLoading={isLoading}
          error={error}
          onRetry={refetch}
          className="space-y-6"
        >
          {page && (
            <>
              {editBase ? (
                <PageEditor
                  mode="edit"
                  initialValues={pageToValues(editBase)}
                  onCancel={() => {
                    update.reset();
                    stopEditing();
                    focusHeading();
                  }}
                  onSave={async (values) => {
                    await update.mutateAsync(updatePageInput(editBase, values));
                    stopEditing();
                    const main = contentRef.current?.closest("main");
                    if (main) main.scrollTop = 0;
                    toast.success("Page saved");
                    focusHeading();
                  }}
                />
              ) : (
                <>
                  <div className="flex gap-2">
                    <Button
                      variant="outline"
                      onClick={() => startEditing(page)}
                    >
                      Edit
                    </Button>
                    {canPublish && (
                      <Button
                        disabled={update.isPending}
                        onClick={() => {
                          update.reset();
                          void update
                            .mutateAsync({
                              pageId,
                              state: isPublished
                                ? PageState.DRAFT
                                : PageState.PUBLISHED,
                            })
                            .then(() => {
                              toast.success(
                                isPublished
                                  ? "Page unpublished"
                                  : "Page published",
                              );
                              focusHeading();
                            })
                            .catch(() => {
                              // Keep the refusal visible and move focus to it.
                            });
                        }}
                      >
                        {isPublished ? "Unpublish" : "Publish"}
                      </Button>
                    )}
                    {canExtendClass ? (
                      <ClassDeleteAction
                        page={page}
                        onDelete={() => remove.mutateAsync({ pageId })}
                        onDeleted={() =>
                          navigate({
                            to: "/pages",
                            search: { state: "DRAFT" },
                          })
                        }
                      />
                    ) : (
                      <DeleteAction
                        entityName={page.displayName}
                        entityType="page"
                        triggerLabel="Delete"
                        onDelete={() => remove.mutateAsync({ pageId })}
                        onDeleted={() =>
                          navigate({
                            to: "/pages",
                            search: { state: "DRAFT" },
                          })
                        }
                      />
                    )}
                  </div>
                  {update.error && (
                    <p
                      ref={updateAlertRef}
                      role="alert"
                      tabIndex={-1}
                      className="text-sm text-destructive"
                    >
                      {pageCollisionMessage(update.error, page, classNames) ??
                        describeError(update.error)}
                    </p>
                  )}
                  <DescriptionCard comment={page.description} />
                  <section className="space-y-2">
                    <h2 className="text-sm font-semibold">Body</h2>
                    <pre className="whitespace-pre-wrap [overflow-wrap:anywhere] text-sm">
                      {page.body || "—"}
                    </pre>
                  </section>
                  <TypedPageDetails
                    page={page}
                    onPreview={setPreviewId}
                    canEditPage
                  />
                </>
              )}
              {canExtendClass ? (
                <ClassPageSections
                  page={page}
                  onPreview={setPreviewId}
                  onAddProperty={() => setCreating("PROPERTY")}
                  onAddRelationship={() => setDraftOpen(true)}
                  addRelationshipRef={addRelationshipRef}
                  canEditPage
                  draftOpen={draftOpen}
                  onDraftDone={() => setDraftOpen(false)}
                  onCreateRelationship={() => {
                    setDraftOpen(false);
                    setCreating("RELATIONSHIP");
                  }}
                />
              ) : (
                <PageRelationships
                  page={page}
                  onPreview={setPreviewId}
                  onAdd={() => setDraftOpen(true)}
                  addRef={addRelationshipRef}
                  canEditPage
                  draftOpen={draftOpen}
                  onDraftDone={() => setDraftOpen(false)}
                />
              )}
            </>
          )}
        </QueryState>
      </div>
      <PagePreviewPanel
        pageId={previewId}
        onPreview={setPreviewId}
        onClose={() => setPreviewId(undefined)}
      />
      {creating && page && (
        <TypedPageCreatePanel
          kind={creating}
          classPage={page}
          returnFocusTo={
            creating === "RELATIONSHIP" ? addRelationshipRef : undefined
          }
          onClose={() => setCreating(undefined)}
          onCreated={() => setCreating(undefined)}
        />
      )}
    </div>
  );
}

function ClassDeleteAction({
  page,
  onDelete,
  onDeleted,
}: {
  page: Page;
  onDelete: () => Promise<unknown>;
  onDeleted: () => void;
}) {
  const model = useClassModel(page.name);
  const properties = model.properties.error
    ? []
    : (model.properties.data?.pages ?? []);
  const relationships =
    mergeRelationshipReads(model.outgoing, model.incoming).data ?? [];
  const references = [...properties, ...relationships];
  const counts = [
    properties.length &&
      `${properties.length} ${properties.length === 1 ? "property" : "properties"}`,
    relationships.length &&
      `${relationships.length} ${relationships.length === 1 ? "relationship" : "relationships"}`,
  ]
    .filter(Boolean)
    .join(" and ");
  return (
    <DeleteAction
      entityName={page.displayName}
      entityType="page"
      triggerLabel="Delete"
      onDelete={onDelete}
      onDeleted={onDeleted}
      confirmationNotice={
        counts ? (
          <p className="text-sm">
            {counts} {references.length === 1 ? "refers" : "refer"} to this
            class.
            {references.length === 1
              ? " Delete it or move it first."
              : " Delete them or move them first."}
          </p>
        ) : undefined
      }
      renderFailure={(error) => (
        <div className="space-y-2">
          <p>
            {error instanceof ConnectError && error.rawMessage
              ? error.rawMessage
              : describeError(error)}
          </p>
          {error instanceof ConnectError &&
            error.code === Code.FailedPrecondition &&
            (references.length ? (
              <>
                <p>
                  Known referencing pages (other references may not be shown):
                </p>
                <ul className="max-h-48 list-inside list-disc overflow-y-auto">
                  {references.map((reference) => (
                    <li key={reference.name}>
                      <Link
                        className="underline"
                        to="/pages/$page"
                        params={{ page: pageIdOf(reference.name) }}
                      >
                        {reference.displayName || pageIdOf(reference.name)}
                      </Link>
                    </li>
                  ))}
                </ul>
              </>
            ) : (
              <p>No known referencing pages are available.</p>
            ))}
        </div>
      )}
    />
  );
}
