import { Code, ConnectError } from "@connectrpc/connect";
import { Link } from "@tanstack/react-router";
import { FileText } from "lucide-react";
import AdminGate from "@/components/AdminGate";
import EntityHeader from "@/components/EntityHeader";
import { QueryState } from "@/components/QueryState";
import { Button } from "@/components/ui/button";
import { describeError } from "@/lib/errors";
import { useGetSnippet } from "@/hooks/snippets";
import PageNew from "@/pages/PageNew";

export default function SnippetPromotion({ snippetId }: { snippetId: string }) {
  return (
    <AdminGate subject="snippets">
      <PromotionEditor snippetId={snippetId} />
    </AdminGate>
  );
}
function PromotionEditor({ snippetId }: { snippetId: string }) {
  const snippet = useGetSnippet(snippetId);
  if (
    snippet.error instanceof ConnectError &&
    snippet.error.code === Code.NotFound
  ) {
    return (
      <>
        <EntityHeader
          name="New page"
          Icon={FileText}
          root={{ label: "Pages", to: "/pages" }}
        />
        <div className="space-y-3 p-6">
          <p role="alert" className="text-sm text-destructive">
            {describeError(snippet.error)}
          </p>
          <Button asChild variant="outline">
            <Link to="/snippets">Back to Snippets</Link>
          </Button>
        </div>
      </>
    );
  }
  return (
    <QueryState
      isLoading={snippet.isLoading}
      error={snippet.error}
      onRetry={snippet.refetch}
    >
      {snippet.data && (
        <>
          <PageNew
            initialValues={{
              displayName: snippet.data.displayName,
              body: snippet.data.body,
              synonyms: [...snippet.data.synonyms],
              domain: snippet.data.domains[0] || "",
              description: "",
              pageType: "DEFAULT",
            }}
            initialLinks={snippet.data.assetLinks}
            sourceSnippet={{
              displayName: snippet.data.displayName || snippet.data.name,
              source: snippet.data.source || undefined,
            }}
          />
        </>
      )}
    </QueryState>
  );
}
