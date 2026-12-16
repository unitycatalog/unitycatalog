import { useState } from "react";
import { Link } from "@tanstack/react-router";
import type { DomainAsset } from "@/gen/uc/v1/domain_pb";
import { useListSchemas } from "@/hooks/schemas";
import { useListTables } from "@/hooks/tables";
import { useListViews } from "@/hooks/views";
import { useListVolumes } from "@/hooks/volumes";
import { useListModels } from "@/hooks/models";
import { useListFunctions } from "@/hooks/functions";
import { QueryState } from "@/components/QueryState";
import { splitFullName } from "@/lib/uc";

const tagIdentity = (type: string, fullName: string) =>
  `${type === "metric_view" ? "table" : type.toLowerCase()}:${fullName}`;

// Directly tagged parents expand only when requested; child lists drain their pages.
export default function DomainAssets({ assets }: { assets: DomainAsset[] }) {
  if (!assets.length)
    return <p className="text-sm text-muted-foreground">No assets.</p>;
  const directKeys = new Set(
    assets.map((asset) => tagIdentity(asset.securableType, asset.fullName)),
  );
  return (
    <ul className="space-y-2">
      {assets.map((asset) => (
        <Asset
          key={`${asset.securableType}:${asset.fullName}`}
          type={asset.securableType}
          fullName={asset.fullName}
          direct
          directKeys={directKeys}
        />
      ))}
    </ul>
  );
}

function Asset({
  type,
  fullName,
  direct = false,
  directKeys,
}: {
  type: string;
  fullName: string;
  direct?: boolean;
  directKeys: Set<string>;
}) {
  const [open, setOpen] = useState(false);
  const expandable = type === "catalog" || type === "schema";
  return (
    <li>
      <div className="flex items-center gap-2 text-sm">
        {expandable && (
          <button
            type="button"
            aria-label={`${open ? "Collapse" : "Expand"} ${fullName}`}
            aria-expanded={open}
            onClick={() => setOpen(!open)}
            className="rounded border px-2"
          >
            {open ? "−" : "+"}
          </button>
        )}
        <AssetLink type={type} fullName={fullName} direct={direct} />
        <span className="text-muted-foreground">
          {type} · {direct ? "Direct" : "Inherited"}
        </span>
      </div>
      {open &&
        (type === "catalog" ? (
          <CatalogChildren catalog={fullName} directKeys={directKeys} />
        ) : (
          <SchemaChildren fullName={fullName} directKeys={directKeys} />
        ))}
    </li>
  );
}

function CatalogChildren({
  catalog,
  directKeys,
}: {
  catalog: string;
  directKeys: Set<string>;
}) {
  const schemas = useListSchemas(catalog);
  return (
    <div className="ml-6 mt-2">
      <QueryState
        isLoading={schemas.isLoading}
        error={schemas.error}
        onRetry={schemas.refetch}
        retryNotFound
      >
        <ul className="space-y-2">
          {(schemas.data?.schemas ?? []).map((schema) => (
            <Asset
              key={schema.fullName}
              type="schema"
              fullName={schema.fullName || `${catalog}.${schema.name}`}
              direct={directKeys.has(
                tagIdentity(
                  "schema",
                  schema.fullName || `${catalog}.${schema.name}`,
                ),
              )}
              directKeys={directKeys}
            />
          ))}
        </ul>
      </QueryState>
    </div>
  );
}

type ChildRead = {
  isLoading: boolean;
  error: Error | null;
  refetch: () => unknown;
};
type ChildItem = { type: string; fullName: string };

function SchemaChildren({
  fullName,
  directKeys,
}: {
  fullName: string;
  directKeys: Set<string>;
}) {
  const [catalog, schema] = splitFullName(fullName);
  const tables = useListTables(catalog, schema);
  const views = useListViews(catalog, schema);
  const volumes = useListVolumes(catalog, schema);
  const models = useListModels(catalog, schema);
  const functions = useListFunctions(catalog, schema);
  const groups: { label: string; read: ChildRead; items: ChildItem[] }[] = [
    {
      label: "Tables",
      read: tables,
      items: (tables.data?.tables ?? []).map((item) => ({
        type: "table",
        fullName: item.fullName || `${fullName}.${item.name}`,
      })),
    },
    {
      label: "Metric views",
      read: views,
      items: (views.data?.views ?? []).map((item) => ({
        type: "metric_view",
        fullName: item.fullName || `${fullName}.${item.name}`,
      })),
    },
    {
      label: "Volumes",
      read: volumes,
      items: (volumes.data?.volumes ?? []).map((item) => ({
        type: "volume",
        fullName: item.fullName || `${fullName}.${item.name}`,
      })),
    },
    {
      label: "Functions",
      read: functions,
      items: (functions.data?.functions ?? []).map((item) => ({
        type: "function",
        fullName: item.fullName || `${fullName}.${item.name}`,
      })),
    },
    {
      label: "Models",
      read: models,
      items: (models.data?.models ?? []).map((item) => ({
        type: "registered_model",
        fullName: item.fullName || `${fullName}.${item.name}`,
      })),
    },
  ];
  const empty = groups.every(
    ({ read, items }) => !read.isLoading && !read.error && items.length === 0,
  );
  return (
    <div className="ml-6 mt-2 space-y-2">
      {groups.map(({ label, read, items }) => (
        <section key={label} aria-label={label}>
          <QueryState
            isLoading={read.isLoading}
            error={read.error}
            onRetry={() => void read.refetch()}
            retryNotFound
          >
            <ul className="space-y-2">
              {items.map((item) => (
                <Asset
                  key={`${item.type}:${item.fullName}`}
                  {...item}
                  direct={directKeys.has(tagIdentity(item.type, item.fullName))}
                  directKeys={directKeys}
                />
              ))}
            </ul>
          </QueryState>
        </section>
      ))}
      {empty && <p className="text-sm text-muted-foreground">No assets.</p>}
    </div>
  );
}

function AssetLink({
  type,
  fullName,
  direct,
}: {
  type: string;
  fullName: string;
  direct: boolean;
}) {
  const [catalog, schema, name] = splitFullName(fullName);
  const label = (
    <>
      <span className="font-medium">{name || schema || catalog}</span>
      <span className="block text-xs text-muted-foreground">{fullName}</span>
    </>
  );
  const className = "hover:underline";
  switch (type) {
    case "catalog":
      return (
        <Link to="/catalog/$catalog" params={{ catalog }} className={className}>
          {label}
        </Link>
      );
    case "schema":
      return (
        <Link
          to="/catalog/$catalog/$schema"
          params={{ catalog, schema }}
          className={className}
        >
          {label}
        </Link>
      );
    case "table":
      if (direct)
        return (
          <Link
            to="/catalog/$catalog/$schema/member/$table"
            params={{ catalog, schema, table: name }}
            className={className}
          >
            {label}
          </Link>
        );
      return (
        <Link
          to="/catalog/$catalog/$schema/table/$table"
          params={{ catalog, schema, table: name }}
          className={className}
        >
          {label}
        </Link>
      );
    case "metric_view":
      return (
        <Link
          to="/catalog/$catalog/$schema/view/$view"
          params={{ catalog, schema, view: name }}
          className={className}
        >
          {label}
        </Link>
      );
    case "volume":
      return (
        <Link
          to="/catalog/$catalog/$schema/volume/$volume"
          params={{ catalog, schema, volume: name }}
          className={className}
        >
          {label}
        </Link>
      );
    case "function":
      return (
        <Link
          to="/catalog/$catalog/$schema/function/$function"
          params={{ catalog, schema, function: name }}
          className={className}
        >
          {label}
        </Link>
      );
    case "registered_model":
      return (
        <Link
          to="/catalog/$catalog/$schema/model/$model"
          params={{ catalog, schema, model: name }}
          className={className}
        >
          {label}
        </Link>
      );
    default:
      return <span>{label}</span>;
  }
}
