import { createClient, Code, ConnectError } from "@connectrpc/connect";
import { useTransport } from "@connectrpc/connect-query";
import { useQuery } from "@tanstack/react-query";
import type { PageDataMappingInit } from "@/lib/typedPages";
import { TableService } from "@/gen/uc/v1/table_pb";
import { ViewService } from "@/gen/uc/v1/view_pb";
import { splitFullName } from "@/lib/uc";

export type MappingColumn = { name: string; typeText: string };

const TABLE_ASSET_TYPE = "ASSET_TYPE_UC_TABLE";

// useMappingColumns reads the columns of a table mapping. A metric view is
// read through the view service, but only when the table read says NotFound:
// any other failure (denied, unavailable) is an error, never a fallback. A
// An unmapped property has no columns to read.
export function useMappingColumns(mapping?: PageDataMappingInit) {
  const transport = useTransport();
  const [catalogName, schemaName, name] = splitFullName(mapping?.assetId ?? "");
  const enabled =
    mapping?.assetType === TABLE_ASSET_TYPE &&
    !!catalogName &&
    !!schemaName &&
    !!name;
  return useQuery({
    // The key holds the whole mapping, so a reply for an old selection can
    // never fill a new one.
    queryKey: ["pageMappingColumns", mapping?.assetType, mapping?.assetId],
    enabled,
    queryFn: async ({ signal }) => {
      const tables = createClient(TableService, transport);
      try {
        const { table } = await tables.getTable(
          { table: { catalogName, schemaName, name } },
          { signal },
        );
        return columnsOf(table?.columns);
      } catch (error) {
        if (ConnectError.from(error).code !== Code.NotFound) throw error;
      }
      const views = createClient(ViewService, transport);
      const { view } = await views.getView(
        { view: { catalogName, schemaName, name } },
        { signal },
      );
      return columnsOf(view?.columns);
    },
  });
}

function columnsOf(
  columns: { name: string; typeText?: string }[] | undefined,
): MappingColumn[] {
  return (columns ?? []).map((column) => ({
    name: column.name,
    typeText: column.typeText ?? "",
  }));
}
