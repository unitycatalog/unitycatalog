import type { RefObject } from "react";
import type { Page, PageSummary } from "@/gen/uc/v1/page_pb";
import {
  mergeRelationshipReads,
  toAssetLink,
  useClassModel,
  type SectionQuery,
} from "@/hooks/pageModel";
import {
  DATA_MAPPING_CATEGORY,
  mappingColumnLabel,
  compareProperties,
  datatypeLabel,
  pageIdOf,
} from "@/lib/typedPages";
import AssetLinkList from "@/components/AssetLinkList";
import PageRelationships from "@/components/PageRelationships";
import { QueryState } from "@/components/QueryState";
import { Button } from "@/components/ui/button";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";

// ClassPageSections shows a class's properties and every relationship it is
// part of. Each section reads and fails on its own.
export default function ClassPageSections({
  page,
  onPreview,
  onAddProperty,
  onAddRelationship,
  addRelationshipRef,
  canEditPage = false,
  draftOpen,
  onDraftDone,
  onCreateRelationship,
}: {
  page: Page;
  onPreview: (pageId: string) => void;
  onAddProperty?: () => void;
  onAddRelationship?: () => void;
  addRelationshipRef?: RefObject<HTMLButtonElement | null>;
  canEditPage?: boolean;
  draftOpen?: boolean;
  onDraftDone?: () => void;
  onCreateRelationship?: () => void;
}) {
  const model = useClassModel(page.name);
  const relationships: SectionQuery<PageSummary[]> = mergeRelationshipReads(
    model.outgoing,
    model.incoming,
  );
  return (
    <>
      <PropertiesSection
        properties={model.properties}
        onPreview={onPreview}
        onAdd={onAddProperty}
      />
      <PageRelationships
        page={page}
        relationships={relationships}
        onPreview={onPreview}
        onAdd={onAddRelationship}
        addRef={addRelationshipRef}
        canEditPage={canEditPage}
        draftOpen={draftOpen}
        onDraftDone={onDraftDone}
        onCreateRelationship={onCreateRelationship}
      />
    </>
  );
}

function PropertiesSection({
  properties,
  onPreview,
  onAdd,
}: {
  properties: {
    data?: { pages: PageSummary[] };
    isLoading: boolean;
    error: Error | null;
    refetch: () => unknown;
  };
  onPreview: (pageId: string) => void;
  onAdd?: () => void;
}) {
  const rows = [...(properties.data?.pages ?? [])].sort(compareProperties);
  return (
    <section aria-labelledby="properties-heading" className="space-y-2">
      <div className="flex items-center justify-between">
        <h2 id="properties-heading" className="text-sm font-semibold">
          Properties
        </h2>
        {onAdd && (
          <Button variant="outline" size="sm" onClick={onAdd}>
            Add property
          </Button>
        )}
      </div>
      <QueryState
        className="space-y-2"
        isLoading={properties.isLoading}
        error={properties.error}
        onRetry={properties.refetch}
      >
        {rows.length === 0 ? (
          <p className="text-sm text-muted-foreground">No properties.</p>
        ) : (
          <Table className="table-fixed">
            <TableHeader>
              <TableRow>
                <TableHead className="w-1/5 whitespace-normal">Name</TableHead>
                <TableHead className="w-[10%] whitespace-normal">
                  Type
                </TableHead>
                <TableHead className="w-1/4 whitespace-normal">
                  Data mapping
                </TableHead>
                <TableHead className="w-1/5 whitespace-normal">
                  Column mapping
                </TableHead>
                <TableHead className="w-1/4 whitespace-normal">
                  Description
                </TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {rows.map((property) => (
                <TableRow key={property.name}>
                  <TableCell className="whitespace-normal [overflow-wrap:anywhere]">
                    <button
                      type="button"
                      className="text-left font-medium underline underline-offset-2 focus-visible:rounded-sm focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                      onClick={() => onPreview(pageIdOf(property.name))}
                    >
                      {property.displayName || pageIdOf(property.name)}
                    </button>
                  </TableCell>
                  <TableCell className="whitespace-normal [overflow-wrap:anywhere]">
                    {datatypeLabel(property.datatype) || "—"}
                  </TableCell>
                  <TableCell className="whitespace-normal [overflow-wrap:anywhere]">
                    {property.dataMapping?.assetId ? (
                      <AssetLinkList
                        links={[
                          toAssetLink({
                            category: DATA_MAPPING_CATEGORY,
                            assetType: property.dataMapping.assetType,
                            assetId: property.dataMapping.assetId,
                          }),
                        ]}
                        showCategoryLabel={false}
                      />
                    ) : (
                      "—"
                    )}
                  </TableCell>
                  <TableCell className="whitespace-normal [overflow-wrap:anywhere]">
                    {mappingColumnLabel(property)}
                  </TableCell>
                  <TableCell className="whitespace-normal [overflow-wrap:anywhere]">
                    {property.description || "—"}
                  </TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        )}
      </QueryState>
    </section>
  );
}
