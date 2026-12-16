import { useEffect, useRef, useState, type FormEvent } from "react";
import { Link, useNavigate } from "@tanstack/react-router";
import AdminGate from "@/components/AdminGate";
import AssetLinkList from "@/components/AssetLinkList";
import FormField from "@/components/FormField";
import { QueryState } from "@/components/QueryState";
import { Button } from "@/components/ui/button";
import { Card, CardContent } from "@/components/ui/card";
import { Input } from "@/components/ui/input";
import { cn } from "@/lib/utils";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import { useSnippetPages, useGetSnippet } from "@/hooks/snippets";
import { useListKnowledgeSources } from "@/hooks/knowledge";
import { useListDomains } from "@/hooks/domains";
import { describeError } from "@/lib/errors";

type Filters = { source?: string; domain?: string; table?: string };
export default function Snippets(filters: Filters) {
  return (
    <div className="min-w-0 space-y-4 p-6">
      <h1 className="text-lg font-semibold">Snippets</h1>
      <AdminGate subject="snippets">
        <SnippetList {...filters} />
      </AdminGate>
    </div>
  );
}
function SnippetList(filters: Filters) {
  const navigate = useNavigate();
  const [values, setValues] = useState(filters);
  const [selected, setSelected] = useState("");
  useEffect(() => {
    setValues(filters);
    setSelected("");
  }, [filters.source, filters.domain, filters.table]);
  const pages = useSnippetPages(filters);
  const sources = useListKnowledgeSources();
  const domains = useListDomains();
  const submit = (event: FormEvent) => {
    event.preventDefault();
    void navigate({
      to: "/snippets",
      search: {
        source: values.source?.trim() || undefined,
        domain: values.domain?.trim() || undefined,
        table: values.table?.trim() || undefined,
      },
    });
  };
  return (
    <div className="min-w-0 space-y-4">
      <form onSubmit={submit} className="grid min-w-0 gap-3 md:grid-cols-3">
        <FormField id="snippet-source" label="Source">
          <Select
            value={values.source || "__any__"}
            onValueChange={(value) =>
              setValues({
                ...values,
                source: value === "__any__" ? undefined : value,
              })
            }
            disabled={sources.isLoading || !!sources.error}
          >
            <SelectTrigger
              id="snippet-source"
              aria-label="Source"
              className="w-full min-w-0 overflow-hidden"
            >
              <SelectValue className="min-w-0 truncate" />
            </SelectTrigger>
            <SelectContent>
              <SelectItem value="__any__">Any</SelectItem>
              {values.source &&
                sources.data &&
                !sources.data.sources.some(
                  (source) => source.name === values.source,
                ) && (
                  <SelectItem value={values.source}>{values.source}</SelectItem>
                )}
              {sources.data?.sources.map((source) => (
                <SelectItem key={source.name} value={source.name}>
                  {source.displayName || source.name}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
          {sources.error && (
            <div role="alert">
              <p>{describeError(sources.error)}</p>
              <Button
                type="button"
                variant="outline"
                size="sm"
                onClick={() => void sources.refetch()}
              >
                Retry source names
              </Button>
            </div>
          )}
        </FormField>
        <FormField id="snippet-domain" label="Domain">
          <Select
            value={values.domain || "__any__"}
            onValueChange={(value) =>
              setValues({
                ...values,
                domain: value === "__any__" ? undefined : value,
              })
            }
            disabled={domains.isLoading || !!domains.error}
          >
            <SelectTrigger
              id="snippet-domain"
              aria-label="Domain"
              className="w-full min-w-0 overflow-hidden"
            >
              <SelectValue className="min-w-0 truncate" />
            </SelectTrigger>
            <SelectContent>
              <SelectItem value="__any__">Any</SelectItem>
              {values.domain &&
                domains.data &&
                !domains.data.domains.some(
                  (domain) => domain.name === values.domain,
                ) && (
                  <SelectItem value={values.domain}>{values.domain}</SelectItem>
                )}
              {domains.data?.domains.map((domain) => (
                <SelectItem key={domain.name} value={domain.name}>
                  {domain.domainId || domain.name}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
          {domains.error && (
            <div role="alert">
              <p>{describeError(domains.error)}</p>
              <Button
                type="button"
                variant="outline"
                size="sm"
                onClick={() => void domains.refetch()}
              >
                Retry domains
              </Button>
            </div>
          )}
        </FormField>
        <FormField id="snippet-table" label="Table">
          <Input
            id="snippet-table"
            value={values.table ?? ""}
            placeholder="catalog.schema.table"
            onChange={(event) =>
              setValues({ ...values, table: event.target.value })
            }
          />
        </FormField>
        <Button type="submit" className="w-fit">
          Apply filters
        </Button>
      </form>
      <div className="grid min-w-0 gap-6 lg:grid-cols-2">
        <section className="min-w-0 space-y-3" aria-label="Snippet list">
          <QueryState
            isLoading={pages.isLoading}
            error={pages.data ? null : pages.error}
            onRetry={pages.refetch}
          >
            {pages.data?.pages.flatMap((page) => page.snippets).length ? (
              <ul className="space-y-3">
                {pages.data.pages
                  .flatMap((page) => page.snippets)
                  .map((snippet) => {
                    const id = snippet.name.replace(/^snippets\//, "");
                    const source = sources.data?.sources.find(
                      (item) => item.name === snippet.source,
                    );
                    return (
                      <li key={snippet.name} className="min-w-0">
                        <Card
                          className={cn(
                            "gap-0 py-0 transition-colors",
                            selected === id
                              ? "border-primary bg-accent"
                              : "hover:border-ring",
                          )}
                        >
                          <CardContent className="p-3">
                            <button
                              type="button"
                              className="w-full min-w-0 text-left font-medium [overflow-wrap:anywhere]"
                              aria-pressed={selected === id}
                              onClick={() => setSelected(id)}
                            >
                              {snippet.displayName || snippet.name}
                            </button>
                            <p className="mt-1 text-xs text-muted-foreground [overflow-wrap:anywhere]">
                              {source?.displayName ||
                                snippet.source ||
                                "Unknown source"}
                              {" · "}
                              {snippet.externalId ||
                                snippet.createTime ||
                                "No external ID"}
                            </p>
                          </CardContent>
                        </Card>
                      </li>
                    );
                  })}
              </ul>
            ) : (
              <p>No snippets.</p>
            )}
            {pages.hasNextPage && (
              <Button
                type="button"
                variant="outline"
                disabled={pages.isFetchingNextPage}
                onClick={() => void pages.fetchNextPage()}
              >
                Load more
              </Button>
            )}
            {pages.isFetchNextPageError && (
              <p role="alert">{describeError(pages.error)}</p>
            )}
          </QueryState>
        </section>
        <section
          className="min-w-0 [overflow-wrap:anywhere] lg:sticky lg:top-0 lg:self-start"
          aria-label="Snippet detail"
        >
          {selected ? (
            <SnippetDetail id={selected} sources={sources} />
          ) : (
            <p>Select a snippet to see its details.</p>
          )}
        </section>
      </div>
    </div>
  );
}
function SnippetDetail({
  id,
  sources,
}: {
  id: string;
  sources: ReturnType<typeof useListKnowledgeSources>;
}) {
  const snippet = useGetSnippet(id);
  const headingRef = useRef<HTMLHeadingElement>(null);
  const data = snippet.data;
  useEffect(() => {
    if (data) headingRef.current?.focus();
  }, [id, data]);
  const source = sources.data?.sources.find(
    (item) => item.name === data?.source,
  );
  return (
    <QueryState
      isLoading={snippet.isLoading}
      error={snippet.error}
      onRetry={snippet.refetch}
    >
      {data && (
        <Card className="gap-0 py-0">
          <CardContent className="min-w-0 space-y-4 p-4">
            <h2
              ref={headingRef}
              tabIndex={-1}
              className="text-lg font-semibold"
            >
              {data.displayName || data.name}
            </h2>
            <Button asChild>
              <Link to="/pages/new" search={{ fromSnippet: id }}>
                Promote to draft page
              </Link>
            </Button>
            <div>
              <h3 className="font-semibold">Body</h3>
              <pre className="whitespace-pre-wrap [overflow-wrap:anywhere] text-sm">
                {data.body || "—"}
              </pre>
            </div>
            <div>
              <h3 className="font-semibold">Synonyms</h3>
              <p>{data.synonyms.join(", ") || "—"}</p>
            </div>
            <div>
              <h3 className="font-semibold">Asset links</h3>
              <AssetLinkList links={data.assetLinks} />
            </div>
            <div>
              <h3 className="font-semibold">Domains</h3>
              <div className="flex flex-wrap gap-x-3">
                {data.domains.length ? (
                  data.domains.map((name) => {
                    const domainId = name.replace(/^domains\//, "");
                    return (
                      <Link
                        key={name}
                        to="/domains/$domain"
                        params={{ domain: domainId }}
                        className="font-medium hover:underline"
                      >
                        {domainId}
                      </Link>
                    );
                  })
                ) : (
                  <span>—</span>
                )}
              </div>
            </div>
            <div>
              <h3 className="font-semibold">Provenance</h3>
              <dl className="space-y-1">
                <div>
                  <dt className="inline font-medium">Source: </dt>
                  <dd className="inline">
                    {source?.displayName || data.source || "—"}
                  </dd>
                </div>
                <div>
                  <dt className="inline font-medium">External ID: </dt>
                  <dd className="inline">{data.externalId || "—"}</dd>
                </div>
                <div>
                  <dt className="inline font-medium">Source update time: </dt>
                  <dd className="inline">{data.sourceUpdateTime || "—"}</dd>
                </div>
                <div>
                  <dt className="inline font-medium">Content hash: </dt>
                  <dd className="inline">{data.contentHash || "—"}</dd>
                </div>
                <div>
                  <dt className="inline font-medium">Created: </dt>
                  <dd className="inline">{data.createTime || "—"}</dd>
                </div>
              </dl>
            </div>
          </CardContent>
        </Card>
      )}
    </QueryState>
  );
}
