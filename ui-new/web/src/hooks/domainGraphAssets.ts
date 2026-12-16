import { create } from "@bufbuild/protobuf";
import { createClient } from "@connectrpc/connect";
import { useTransport } from "@connectrpc/connect-query";
import { useQuery } from "@tanstack/react-query";
import { DomainAssetSchema, type DomainAsset } from "@/gen/uc/v1/domain_pb";
import { SchemaService } from "@/gen/uc/v1/schema_pb";
import { TableService } from "@/gen/uc/v1/table_pb";
import { ViewService } from "@/gen/uc/v1/view_pb";
import { splitFullName } from "@/lib/uc";

// The graph benchmark covers 120 nodes, including the domain itself.
export const GRAPH_NODE_LIMIT = 120;
const GRAPH_LIST_REQUEST_LIMIT = 200;
type RequestBudget = { used: number; reached: boolean };

async function boundedPages<T>(
  fetch: (
    token: string,
    signal: AbortSignal,
  ) => Promise<{ rows: T[]; next: string }>,
  limit: number,
  signal: AbortSignal,
  budget: RequestBudget,
): Promise<{ rows: T[]; truncated: boolean }> {
  const rows: T[] = [];
  const seen = new Set<string>();
  let token = "";
  do {
    signal.throwIfAborted();
    if (budget.used >= GRAPH_LIST_REQUEST_LIMIT) {
      budget.reached = true;
      return { rows, truncated: false };
    }
    if (token && seen.has(token))
      throw new Error("The server repeated a page token.");
    if (token) seen.add(token);
    budget.used++;
    const page = await fetch(token, signal);
    const remaining = limit - rows.length;
    rows.push(...page.rows.slice(0, remaining));
    if (page.rows.length > remaining || (rows.length === limit && page.next)) {
      return { rows, truncated: true };
    }
    token = page.next;
  } while (token);
  return { rows, truncated: false };
}

// Expand tagged parents for the graph, stopping at its table-node budget.
export function useDomainGraphAssets(
  assets: DomainAsset[],
  enabled: boolean,
  maxTables: number,
) {
  const transport = useTransport();
  const identities = assets.map(
    (asset) => `${asset.securableType}:${asset.fullName}`,
  );
  return useQuery({
    queryKey: ["domain-graph-assets", identities, maxTables],
    enabled,
    staleTime: 0,
    queryFn: async ({ signal }) => {
      const schemasClient = createClient(SchemaService, transport);
      const tablesClient = createClient(TableService, transport);
      const viewsClient = createClient(ViewService, transport);
      const names = new Set<string>();
      const scopes = new Set<string>();
      let truncated = false;
      const budget: RequestBudget = { used: 0, reached: false };
      const add = (name: string) => {
        if (!name || names.has(name)) return;
        if (names.size >= maxTables) truncated = true;
        else names.add(name);
      };
      for (const asset of assets) {
        if (asset.securableType === "table") add(asset.fullName);
        if (asset.securableType === "schema") scopes.add(asset.fullName);
      }
      for (const catalog of assets.filter(
        (asset) => asset.securableType === "catalog",
      )) {
        if (names.size >= maxTables) {
          truncated = true;
          break;
        }
        const result = await boundedPages(
          async (pageToken, requestSignal) => {
            const response = await schemasClient.listSchemas(
              {
                catalog: { name: catalog.fullName },
                page: pageToken ? { pageToken } : undefined,
              },
              { signal: requestSignal },
            );
            return {
              rows: response.schemas,
              next: response.page?.nextPageToken ?? "",
            };
          },
          Infinity,
          signal,
          budget,
        );
        truncated ||= result.truncated;
        for (const item of result.rows)
          scopes.add(item.fullName || `${catalog.fullName}.${item.name}`);
        if (budget.reached) break;
      }
      for (const scope of scopes) {
        if (budget.reached) break;
        if (names.size >= maxTables) {
          truncated = true;
          break;
        }
        const [catalogName, schemaName] = splitFullName(scope);
        const input = { schema: { catalogName, name: schemaName } };
        const tables = await boundedPages(
          async (pageToken, requestSignal) => {
            const response = await tablesClient.listTables(
              { ...input, page: pageToken ? { pageToken } : undefined },
              { signal: requestSignal },
            );
            return {
              rows: response.tables,
              next: response.page?.nextPageToken ?? "",
            };
          },
          maxTables - names.size,
          signal,
          budget,
        );
        truncated ||= tables.truncated;
        for (const item of tables.rows)
          add(item.fullName || `${scope}.${item.name}`);
        if (budget.reached) break;
        if (names.size >= maxTables) {
          truncated = true;
          break;
        }
        const views = await boundedPages(
          async (pageToken, requestSignal) => {
            const response = await viewsClient.listViews(
              { ...input, page: pageToken ? { pageToken } : undefined },
              { signal: requestSignal },
            );
            return {
              rows: response.views,
              next: response.page?.nextPageToken ?? "",
            };
          },
          maxTables - names.size,
          signal,
          budget,
        );
        truncated ||= views.truncated;
        for (const item of views.rows)
          add(item.fullName || `${scope}.${item.name}`);
      }
      return {
        assets: [...names].map((fullName) =>
          create(DomainAssetSchema, { securableType: "table", fullName }),
        ),
        truncated,
        requestLimitHit: budget.reached,
      };
    },
  });
}
