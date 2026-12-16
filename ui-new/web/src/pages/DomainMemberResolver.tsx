import { Navigate } from "@tanstack/react-router";
import { TableType } from "@/gen/uc/v1/table_pb";
import { useResolveTableType } from "@/hooks/tables";
import { Button } from "@/components/ui/button";
import { QueryState } from "@/components/QueryState";

export default function DomainMemberResolver({
  catalog,
  schema,
  table,
}: {
  catalog: string;
  schema: string;
  table: string;
}) {
  const lookup = useResolveTableType(`${catalog}.${schema}.${table}`);
  if (
    lookup.isSuccess &&
    !lookup.isFetching &&
    lookup.data !== TableType.UNSPECIFIED
  ) {
    return lookup.data === TableType.METRIC_VIEW ? (
      <Navigate
        to="/catalog/$catalog/$schema/view/$view"
        params={{ catalog, schema, view: table }}
        replace
      />
    ) : (
      <Navigate
        to="/catalog/$catalog/$schema/table/$table"
        params={{ catalog, schema, table }}
        replace
      />
    );
  }
  const error =
    lookup.error ??
    (lookup.isSuccess ? new Error("The table type is unavailable.") : null);
  return (
    <div className="space-y-3 p-6">
      <QueryState
        isLoading={lookup.isLoading || lookup.isFetching}
        error={error}
        onRetry={lookup.refetch}
        retryNotFound
      >
        <p>Opening member…</p>
      </QueryState>
      {error && (
        <Button
          type="button"
          variant="outline"
          size="sm"
          onClick={() => window.history.back()}
        >
          Back
        </Button>
      )}
    </div>
  );
}
