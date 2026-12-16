import { Link } from "@tanstack/react-router";
import AdminGate from "@/components/AdminGate";
import { QueryState } from "@/components/QueryState";
import { useListKnowledgeSources } from "@/hooks/knowledge";

export default function Sources() {
  return (
    <div className="min-w-0 space-y-4 p-6">
      <h1 className="text-lg font-semibold">Sources</h1>
      <AdminGate subject="sources">
        <SourceList />
      </AdminGate>
    </div>
  );
}
function SourceList() {
  const sources = useListKnowledgeSources();
  return (
    <QueryState
      isLoading={sources.isLoading}
      error={sources.error}
      onRetry={sources.refetch}
    >
      {sources.data?.sources.length ? (
        <ul className="space-y-4">
          {sources.data.sources.map((source) => (
            <li
              key={source.name}
              className="min-w-0 space-y-2 rounded-md border p-4 [overflow-wrap:anywhere]"
            >
              <h2 className="font-semibold">
                {source.displayName || source.name}
              </h2>
              {source.description && <p>{source.description}</p>}
              {source.latestRun ? (
                <div>
                  <p>Latest run: {source.latestRun.state || "Unknown"}</p>
                  <p>
                    Created: {source.latestRun.createdCount} · Replaced:{" "}
                    {source.latestRun.replacedCount} · Unchanged:{" "}
                    {source.latestRun.unchangedCount} · Failed:{" "}
                    {source.latestRun.failedCount} · Dropped:{" "}
                    {source.latestRun.droppedCount}
                  </p>
                  <p>
                    Started: {source.latestRun.createTime || "—"} · Finished:{" "}
                    {source.latestRun.finishTime || "—"}
                  </p>
                </div>
              ) : (
                <p>No runs yet.</p>
              )}
              <Link
                to="/snippets"
                search={{ source: source.name }}
                className="underline"
              >
                View snippets
              </Link>
            </li>
          ))}
        </ul>
      ) : (
        <p>No sources.</p>
      )}
    </QueryState>
  );
}
