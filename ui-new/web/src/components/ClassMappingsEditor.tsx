import { useId, useState } from "react";
import type { Page } from "@/gen/uc/v1/page_pb";
import { useListCatalogs } from "@/hooks/catalog";
import { useListSchemas } from "@/hooks/schemas";
import { useListTables } from "@/hooks/tables";
import { useListViews } from "@/hooks/views";
import {
  useCreatePageAssetLink,
  useDeletePageAssetLink,
  useListPageAssetLinks,
} from "@/hooks/pages";
import { toAssetLink } from "@/hooks/pageModel";
import { describeError } from "@/lib/errors";
import { DATA_MAPPING_CATEGORY, pageIdOf } from "@/lib/typedPages";
import AssetLinkList from "@/components/AssetLinkList";
import FormField from "@/components/FormField";
import { QueryState } from "@/components/QueryState";
import { Button } from "@/components/ui/button";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";

const TABLE_ASSET_TYPE = "ASSET_TYPE_UC_TABLE";

// A chosen catalog asset: its asset type and full name.
export type AssetChoice = { assetType: string; assetId: string };

// ClassMappingsEditor lists a class's data mappings, each with its own Remove,
// and adds one from the catalog. Nothing changes on screen until the server
// accepts the change, so a refusal stays visible with its row.
export default function ClassMappingsEditor({ page }: { page: Page }) {
  const pageId = pageIdOf(page.name);
  const links = useListPageAssetLinks(pageId, DATA_MAPPING_CATEGORY);
  const create = useCreatePageAssetLink();
  const remove = useDeletePageAssetLink();
  const [adding, setAdding] = useState(false);
  const [choice, setChoice] = useState<AssetChoice>();
  const [error, setError] = useState("");

  const addMapping = async () => {
    if (!choice) return;
    setError("");
    try {
      await create.mutateAsync({
        pageId,
        category: DATA_MAPPING_CATEGORY,
        assetType: choice.assetType,
        assetId: choice.assetId,
      });
      setAdding(false);
      setChoice(undefined);
    } catch (err) {
      setError(describeError(err, "Failed to add data mapping"));
    }
  };

  const removeMapping = async (name: string) => {
    setError("");
    try {
      await remove.mutateAsync({
        pageId,
        category: DATA_MAPPING_CATEGORY,
        linkId: lastSegment(name),
      });
    } catch (err) {
      setError(describeError(err, "Failed to remove data mapping"));
    }
  };

  return (
    <div className="space-y-2">
      <QueryState
        className="space-y-2"
        isLoading={links.isLoading}
        error={links.error}
        onRetry={links.refetch}
      >
        <ul className="space-y-2 text-sm">
          {(links.data?.assetLinks ?? []).map((link) => (
            <li key={link.name} className="flex flex-wrap items-center gap-3">
              <AssetLinkList
                links={[
                  toAssetLink({ ...link, category: DATA_MAPPING_CATEGORY }),
                ]}
                showCategoryLabel={false}
              />
              <Button
                type="button"
                variant="outline"
                size="sm"
                aria-label={`Remove data mapping ${link.assetId}`}
                onClick={() => void removeMapping(link.name)}
              >
                Remove
              </Button>
            </li>
          ))}
        </ul>
      </QueryState>
      {error && (
        <p role="alert" className="text-sm text-destructive">
          {error}
        </p>
      )}
      {adding ? (
        <div role="group" aria-label="Data mapping" className="space-y-3">
          <CatalogAssetPicker onChoose={setChoice} />
          <div className="flex gap-2">
            <Button
              type="button"
              size="sm"
              disabled={!choice || create.isPending}
              onClick={() => void addMapping()}
            >
              Save data mapping
            </Button>
            <Button
              type="button"
              size="sm"
              variant="outline"
              onClick={() => {
                setAdding(false);
                setChoice(undefined);
                setError("");
              }}
            >
              Cancel
            </Button>
          </div>
        </div>
      ) : (
        <Button
          type="button"
          variant="outline"
          size="sm"
          onClick={() => setAdding(true)}
        >
          Add data mapping
        </Button>
      )}
    </div>
  );
}

// CatalogAssetPicker chooses a table or view through its catalog and schema.
export function CatalogAssetPicker({
  onChoose,
}: {
  onChoose: (choice: AssetChoice | undefined) => void;
}) {
  const id = useId();
  const [catalog, setCatalog] = useState("");
  const [schema, setSchema] = useState("");
  const [asset, setAsset] = useState("");
  const catalogs = useListCatalogs();
  const schemas = useListSchemas(catalog, catalog !== "");
  const tables = useListTables(catalog, schema);
  const views = useListViews(catalog, schema);
  const assets = [
    ...(tables.data?.tables ?? []).map((table) => ({
      key: assetKey(TABLE_ASSET_TYPE, catalog, schema, table.name),
      label: table.name,
    })),
    ...(views.data?.views ?? []).map((view) => ({
      key: assetKey(TABLE_ASSET_TYPE, catalog, schema, view.name),
      label: view.name,
    })),
  ];

  const chooseCatalog = (next: string) => {
    setCatalog(next);
    setSchema("");
    setAsset("");
    onChoose(undefined);
  };
  const chooseSchema = (next: string) => {
    setSchema(next);
    setAsset("");
    onChoose(undefined);
  };
  const chooseAsset = (key: string) => {
    setAsset(key);
    onChoose(parseAssetKey(key));
  };

  return (
    <div className="grid gap-3 sm:grid-cols-3">
      <FormField id={`${id}-catalog`} label="Catalog">
        <Select value={catalog} onValueChange={chooseCatalog}>
          <SelectTrigger
            id={`${id}-catalog`}
            aria-label="Catalog"
            className="w-full"
          >
            <SelectValue placeholder="Choose a catalog" />
          </SelectTrigger>
          <SelectContent>
            {(catalogs.data?.catalogs ?? []).map((item) => (
              <SelectItem key={item.name} value={item.name}>
                {item.name}
              </SelectItem>
            ))}
          </SelectContent>
        </Select>
      </FormField>
      <FormField id={`${id}-schema`} label="Schema">
        <Select value={schema} onValueChange={chooseSchema} disabled={!catalog}>
          <SelectTrigger
            id={`${id}-schema`}
            aria-label="Schema"
            className="w-full"
          >
            <SelectValue placeholder="Choose a schema" />
          </SelectTrigger>
          <SelectContent>
            {(schemas.data?.schemas ?? []).map((item) => (
              <SelectItem key={item.name} value={item.name}>
                {item.name}
              </SelectItem>
            ))}
          </SelectContent>
        </Select>
      </FormField>
      <FormField id={`${id}-asset`} label="Asset">
        <Select value={asset} onValueChange={chooseAsset} disabled={!schema}>
          <SelectTrigger
            id={`${id}-asset`}
            aria-label="Asset"
            className="w-full"
          >
            <SelectValue placeholder="Choose an asset" />
          </SelectTrigger>
          <SelectContent>
            {assets.map((item) => (
              <SelectItem key={item.key} value={item.key}>
                {item.label}
              </SelectItem>
            ))}
          </SelectContent>
        </Select>
      </FormField>
    </div>
  );
}

// An asset choice is one select value: its type and full name.
function assetKey(
  assetType: string,
  catalog: string,
  schema: string,
  name: string,
): string {
  return JSON.stringify([assetType, `${catalog}.${schema}.${name}`]);
}

function parseAssetKey(key: string): AssetChoice {
  const [assetType, assetId] = JSON.parse(key) as [string, string];
  return { assetType, assetId };
}

function lastSegment(name: string): string {
  return name.split("/").pop() ?? "";
}
