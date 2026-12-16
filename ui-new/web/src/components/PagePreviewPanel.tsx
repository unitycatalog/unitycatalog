import { useLayoutEffect, useRef } from "react";
import { Code, ConnectError } from "@connectrpc/connect";
import { Link } from "@tanstack/react-router";
import { useGetPage } from "@/hooks/pages";
import { isCuratedPageType, pageIdOf } from "@/lib/typedPages";
import DescriptionCard from "@/components/DescriptionCard";
import TypedPageDetails from "@/components/TypedPageDetails";
import { Button } from "@/components/ui/button";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { Skeleton } from "@/components/ui/skeleton";

// PagePreviewPanel is a read-only side panel for one page. It reads the page
// on its own, so it never shares a section's state with the page behind it,
// and it renders the page's details and body without the class sections.
// Previewing another page from inside replaces this one through onPreview.
export default function PagePreviewPanel({
  pageId,
  onPreview,
  onClose,
}: {
  pageId?: string;
  onPreview: (pageId: string) => void;
  onClose: () => void;
}) {
  const preview = useGetPage(pageId ?? "");
  // Only data confirmed by the latest fetch is shown. A cached page waits for a
  // refetch after an invalidation: its details keep their structure but every
  // value reads "Loading…", and a failed refetch shows no old data. Mounted
  // controls keep their elements, so a focused one keeps focus.
  const settled = !preview.isLoading && !preview.isFetching && !preview.error;
  const page = settled ? preview.data : undefined;
  const title = page
    ? `Preview: ${page.displayName || pageId}`
    : "Page preview";
  // The control that opened the panel. Radix only restores focus to a trigger
  // rendered by Dialog itself, so the opener is recorded before the dialog
  // takes focus and returned to on close. A page previewed from inside does not
  // replace it: the control that was first focused stays the opener.
  const openerRef = useRef<HTMLElement | null>(null);
  useLayoutEffect(() => {
    if (pageId && !openerRef.current) {
      openerRef.current = document.activeElement as HTMLElement;
    }
  }, [pageId]);
  return (
    <Dialog
      open={Boolean(pageId)}
      onOpenChange={(open) => {
        if (!open) onClose();
      }}
    >
      <DialogContent
        onCloseAutoFocus={(event) => {
          event.preventDefault();
          openerRef.current?.focus();
          openerRef.current = null;
        }}
        className="top-0 right-0 left-auto h-full max-h-none w-full min-w-0 max-w-md translate-x-0 translate-y-0 content-start gap-4 overflow-y-auto rounded-none [&>*]:min-w-0 [&>*]:max-w-full sm:max-w-md"
      >
        <DialogHeader className="min-w-0 max-w-full pr-8">
          <DialogTitle className="leading-normal [overflow-wrap:anywhere]">
            {title}
          </DialogTitle>
          <DialogDescription>Read-only summary of the page.</DialogDescription>
        </DialogHeader>
        {preview.error ? (
          <PreviewError
            error={preview.error}
            onRetry={() => void preview.refetch()}
          />
        ) : preview.data ? (
          <>
            {page ? (
              <>
                <DescriptionCard comment={page.description} />
                <section className="space-y-2">
                  <h2 className="text-sm font-semibold">Body</h2>
                  <pre className="whitespace-pre-wrap [overflow-wrap:anywhere] text-sm">
                    {page.body || "—"}
                  </pre>
                </section>
              </>
            ) : (
              <Skeleton className="h-24 w-full" />
            )}
            <TypedPageDetails
              page={preview.data}
              pending={!settled}
              onPreview={onPreview}
            />
            {page && (
              <div className="flex flex-wrap gap-2">
                <Button asChild variant="outline" size="sm">
                  <Link
                    to="/pages/$page"
                    params={{ page: pageIdOf(page.name) }}
                  >
                    Open page
                  </Link>
                </Button>
                {isCuratedPageType(page.pageType) && (
                  <Button asChild variant="outline" size="sm">
                    <Link
                      to="/pages/$page"
                      params={{ page: pageIdOf(page.name) }}
                      search={{ edit: true }}
                      onClick={onClose}
                    >
                      Edit
                    </Link>
                  </Button>
                )}
              </div>
            )}
          </>
        ) : (
          <Skeleton className="h-24 w-full" />
        )}
      </DialogContent>
    </Dialog>
  );
}

// PreviewError says nothing about a page the caller cannot read. Only a
// failure that may pass on a retry offers Try again.
function PreviewError({
  error,
  onRetry,
}: {
  error: Error;
  onRetry: () => void;
}) {
  if (
    error instanceof ConnectError &&
    (error.code === Code.NotFound || error.code === Code.PermissionDenied)
  ) {
    return (
      <p role="alert" className="text-sm text-destructive">
        This page is unavailable or you do not have access to it.
      </p>
    );
  }
  return (
    <div role="alert" className="space-y-2 text-sm text-destructive">
      <p>Could not load this page.</p>
      <Button type="button" variant="outline" size="sm" onClick={onRetry}>
        Try again
      </Button>
    </div>
  );
}
