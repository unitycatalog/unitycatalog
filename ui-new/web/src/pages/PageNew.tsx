import { useEffect, useRef, useState } from "react";
import { Link, useNavigate } from "@tanstack/react-router";
import { PageState } from "@/gen/uc/v1/page_pb";
import type { AssetLink } from "@/gen/uc/v1/snippet_pb";
import { describeError } from "@/lib/errors";
import { Button } from "@/components/ui/button";
import { FileText } from "lucide-react";
import { toast } from "sonner";
import { useListDomains } from "@/hooks/domains";
import { useCreatePage, useCreatePageAssetLink } from "@/hooks/pages";
import EntityHeader from "@/components/EntityHeader";
import PageEditor from "@/components/PageEditor";
import { QueryState } from "@/components/QueryState";
import { createPageInput, type PageValues } from "@/lib/typedPages";

const emptyPage: PageValues = {
  displayName: "",
  description: "",
  synonyms: [],
  body: "",
  domain: "",
  pageType: "DEFAULT",
};

type LinkFailure = { link: AssetLink; message: string; retryable: boolean };

export default function PageNew({
  initialValues = emptyPage,
  initialLinks,
  sourceSnippet,
}: {
  initialValues?: PageValues;
  initialLinks?: AssetLink[];
  sourceSnippet?: { displayName: string; source?: string };
} = {}) {
  const navigate = useNavigate();
  const domains = useListDomains();
  const createPage = useCreatePage();
  const createLink = useCreatePageAssetLink();
  const [failures, setFailures] = useState<LinkFailure[]>([]);
  const [createdId, setCreatedId] = useState("");
  const [retrying, setRetrying] = useState(false);
  const [navigating, setNavigating] = useState(false);
  const [navigationError, setNavigationError] = useState("");
  const pageContainerRef = useRef<HTMLDivElement>(null);
  const linkErrorRef = useRef<HTMLDivElement>(null);
  useEffect(() => {
    if ((failures.length || navigationError) && !retrying)
      linkErrorRef.current?.focus();
  }, [failures, navigationError, retrying]);
  const createAttempt = useRef<{
    payloadKey: string;
    requestId: string;
  } | null>(null);
  const previewLinks = (initialLinks ?? []).flatMap((link) => {
    const category = promotionLinkCategory(link.assetType);
    return category ? [{ category, assetId: link.assetId }] : [];
  });

  const finish = async (pageId: string) => {
    const main = pageContainerRef.current?.closest("main");
    if (main) main.scrollTop = 0;
    toast.success("Page created");
    setNavigating(true);
    try {
      await navigate({
        to: "/pages/$page",
        params: { page: pageId },
        state: { focusHeading: true },
      });
    } catch (error) {
      setNavigationError(describeError(error));
      setNavigating(false);
    }
  };

  const addLinks = async (
    pageId: string,
    links: AssetLink[],
    retained: LinkFailure[] = [],
  ) => {
    const errors: LinkFailure[] = [...retained];
    for (const link of links) {
      const category = promotionLinkCategory(link.assetType);
      if (!category) {
        errors.push({
          link,
          message: `Not copied: unsupported asset type ${link.assetType}`,
          retryable: false,
        });
        continue;
      }
      try {
        await createLink.mutateAsync({
          pageId,
          category,
          assetType: link.assetType,
          assetScopeId: link.assetScopeId || undefined,
          assetId: link.assetId,
        });
      } catch (error) {
        errors.push({ link, message: describeError(error), retryable: true });
      }
    }
    setFailures(errors);
    if (!errors.length) await finish(pageId);
  };

  const save = async (values: PageValues) => {
    const payload = createPageInput(values);
    const payloadKey = JSON.stringify(payload);
    // A lost response is safe to retry, but changed content needs a new key.
    if (createAttempt.current?.payloadKey !== payloadKey) {
      createAttempt.current = { payloadKey, requestId: crypto.randomUUID() };
    }
    const response = await createPage.mutateAsync({
      ...payload,
      state: initialLinks ? PageState.DRAFT : undefined,
      requestId: createAttempt.current.requestId,
    });
    if (!response.page?.name) throw new Error("Create page returned no page");
    const pageId = response.page.name.replace(/^pages\//, "");
    setCreatedId(pageId);
    await addLinks(pageId, initialLinks ?? []);
  };

  return (
    <div ref={pageContainerRef}>
      <EntityHeader
        name="New page"
        Icon={FileText}
        root={{ label: "Pages", to: "/pages" }}
      />
      <div className="space-y-4 p-6">
        {sourceSnippet && !createdId && (
          <section className="space-y-2 rounded-md border p-3 text-sm">
            <p>
              From snippet{" "}
              <Link
                to="/snippets"
                search={{ source: sourceSnippet.source || undefined }}
                className="font-medium underline"
              >
                {sourceSnippet.displayName}
              </Link>
            </p>
            <div>
              <h2 className="font-semibold">Links to create</h2>
              {previewLinks.length ? (
                <ul aria-label="Links to create" className="space-y-1">
                  {previewLinks.map((link, index) => (
                    <li
                      key={`${link.category}:${link.assetId}:${index}`}
                      className="[overflow-wrap:anywhere]"
                    >
                      <span className="font-medium">{link.category}</span>
                      {": "}
                      {link.assetId}
                    </li>
                  ))}
                </ul>
              ) : (
                <p className="text-muted-foreground">No links to create.</p>
              )}
            </div>
          </section>
        )}
        {createdId ? (
          <div
            ref={linkErrorRef}
            tabIndex={-1}
            className="space-y-3"
            role={failures.length || navigationError ? "alert" : "status"}
          >
            {failures.length ? (
              <>
                <p>The draft was created, but some links could not be added.</p>
                <ul className="list-inside list-disc [overflow-wrap:anywhere]">
                  {failures.map(({ link, message }, index) => (
                    <li key={`${link.assetType}:${link.assetId}:${index}`}>
                      {link.assetId}: {message}
                    </li>
                  ))}
                </ul>
              </>
            ) : navigationError ? (
              <p>Draft created, but navigation failed: {navigationError}</p>
            ) : (
              <p>{navigating ? "Opening draft…" : "Adding links to draft…"}</p>
            )}
            {failures.some((failure) => failure.retryable) && (
              <Button
                type="button"
                disabled={retrying}
                onClick={async () => {
                  setRetrying(true);
                  try {
                    await addLinks(
                      createdId,
                      failures
                        .filter((failure) => failure.retryable)
                        .map(({ link }) => link),
                      failures.filter((failure) => !failure.retryable),
                    );
                  } finally {
                    setRetrying(false);
                  }
                }}
              >
                Retry failed links
              </Button>
            )}{" "}
            {(failures.length > 0 || navigating || navigationError) && (
              <Link
                to="/pages/$page"
                params={{ page: createdId }}
                className="underline"
              >
                Go to draft
              </Link>
            )}
          </div>
        ) : (
          <QueryState
            className="space-y-4"
            isLoading={domains.isLoading}
            error={domains.error}
            onRetry={domains.refetch}
          >
            {domains.data && (
              <PageEditor
                mode="create"
                initialValues={initialValues}
                domains={domains.data.domains}
                onSave={save}
              />
            )}
          </QueryState>
        )}
      </div>
    </div>
  );
}

function promotionLinkCategory(
  assetType: string,
): "RELATED_ASSETS" | "SOURCE" | undefined {
  if (assetType === "ASSET_TYPE_UC_TABLE") return "RELATED_ASSETS";
  if (assetType === "ASSET_TYPE_EXTERNAL_URL") return "SOURCE";
}
