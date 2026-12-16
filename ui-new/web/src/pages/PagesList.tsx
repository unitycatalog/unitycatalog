import { Link, useNavigate } from "@tanstack/react-router";
import { toast } from "sonner";
import { PageState, type PageSummary } from "@/gen/uc/v1/page_pb";
import { useListPages, useUpdatePage } from "@/hooks/pages";
import { useClassNames } from "@/hooks/pageModel";
import { formatRfc3339, searchParamString } from "@/lib/uc";
import { pageStateLabel } from "@/lib/pageState";
import {
  isKnownPageType,
  pageContextLabel,
  pageCollisionMessage,
  pageTypeLabel,
} from "@/lib/typedPages";
import { describeError } from "@/lib/errors";
import FormField from "@/components/FormField";
import PageTypeFilter from "@/components/PageTypeFilter";
import { QueryState } from "@/components/QueryState";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";

export type PageSearch = { state: "DRAFT" | "PUBLISHED"; pageType?: string };

// Only known page types may be sent as list filters.
export function parsePageSearch(raw: Record<string, unknown>): PageSearch {
  const pageType = searchParamString(raw.pageType);
  return {
    state: searchParamString(raw.state) === "PUBLISHED" ? "PUBLISHED" : "DRAFT",
    ...(pageType && isKnownPageType(pageType) ? { pageType } : {}),
  };
}

export default function PagesList({
  state = "DRAFT",
  pageType,
}: {
  state?: PageSearch["state"];
  pageType?: string;
}) {
  const navigate = useNavigate();
  const pages = useListPages({
    state: state === "PUBLISHED" ? PageState.PUBLISHED : PageState.DRAFT,
    pageType,
  });
  const orderedPages = [...(pages.data?.pages ?? [])].sort(
    (a, b) => timestamp(b.updateTime) - timestamp(a.updateTime),
  );
  // Class names for the context beside property and relationship names.
  const classNames = useClassNames();
  return (
    <div className="space-y-4 p-6">
      <div className="flex items-center justify-between">
        <h1 className="text-lg font-semibold">Pages</h1>
        <Button asChild>
          <Link to="/pages/new">New page</Link>
        </Button>
      </div>
      <FormField id="page-state" label="State">
        <Select
          value={state}
          onValueChange={(value) =>
            navigate({
              to: "/pages",
              search: parsePageSearch({ state: value, pageType }),
            })
          }
        >
          <SelectTrigger id="page-state" aria-label="State">
            <SelectValue />
          </SelectTrigger>
          <SelectContent>
            <SelectItem value="DRAFT">Draft</SelectItem>
            <SelectItem value="PUBLISHED">Published</SelectItem>
          </SelectContent>
        </Select>
      </FormField>
      <PageTypeFilter
        value={pageType}
        onChange={(value) =>
          navigate({
            to: "/pages",
            search: parsePageSearch({ state, pageType: value }),
          })
        }
      />
      <QueryState
        className="space-y-4"
        isLoading={pages.isLoading}
        error={pages.error}
        onRetry={pages.refetch}
      >
        {orderedPages.length === 0 ? (
          <p className="text-sm text-muted-foreground">No pages.</p>
        ) : (
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Name</TableHead>
                <TableHead>Type</TableHead>
                <TableHead>Domain</TableHead>
                <TableHead>State</TableHead>
                <TableHead>Updated</TableHead>
                <TableHead>Actions</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {orderedPages.map((page) => (
                <PageRow key={page.name} page={page} classNames={classNames} />
              ))}
            </TableBody>
          </Table>
        )}
      </QueryState>
    </div>
  );
}

function timestamp(value: string): number {
  const parsed = Date.parse(value);
  return Number.isNaN(parsed) ? 0 : parsed;
}

function PageRow({
  page,
  classNames,
}: {
  page: PageSummary;
  classNames?: Map<string, string>;
}) {
  const navigate = useNavigate();
  const update = useUpdatePage();
  const isPublished = page.state === PageState.PUBLISHED;
  const canPublish = page.state === PageState.DRAFT || isPublished;
  const pageId = page.name.slice("pages/".length);
  const context = pageContextLabel(page, classNames);
  return (
    <TableRow>
      <TableCell>
        <Link
          to="/pages/$page"
          params={{ page: pageId }}
          className="font-medium hover:underline"
        >
          {page.displayName}
          {context && <span className="text-muted-foreground">{context}</span>}
        </Link>
      </TableCell>
      <TableCell>{pageTypeLabel(page.pageType)}</TableCell>
      <TableCell>
        <Link
          to="/domains/$domain"
          params={{ domain: page.domain.slice("domains/".length) }}
          className="hover:underline"
        >
          {page.domain.slice("domains/".length)}
        </Link>
      </TableCell>
      <TableCell>
        <Badge variant="secondary">{pageStateLabel(page.state)}</Badge>
      </TableCell>
      <TableCell>{formatRfc3339(page.updateTime)}</TableCell>
      <TableCell>
        {canPublish && (
          <Button
            size="sm"
            disabled={update.isPending}
            onClick={() =>
              update.mutate(
                {
                  pageId,
                  state: isPublished ? PageState.DRAFT : PageState.PUBLISHED,
                },
                {
                  onSuccess: () => {
                    toast.success(
                      isPublished ? "Page unpublished" : "Page published",
                    );
                    navigate({ to: "/pages/$page", params: { page: pageId } });
                  },
                },
              )
            }
          >
            {isPublished ? "Unpublish" : "Publish"}
          </Button>
        )}
        {update.error && (
          <p role="alert" className="text-sm text-destructive">
            {pageCollisionMessage(update.error, page, classNames) ??
              describeError(update.error)}
          </p>
        )}
      </TableCell>
    </TableRow>
  );
}
