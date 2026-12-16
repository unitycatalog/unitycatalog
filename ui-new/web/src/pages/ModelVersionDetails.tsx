import { Box } from "lucide-react";
import { useNavigate } from "@tanstack/react-router";
import { toast } from "sonner";
import { useOptionalAuth } from "@/context/auth-context";
import {
  useDeleteModelVersion,
  useFinalizeModelVersion,
  useGetModelVersion,
  parseModelVersion,
  useUpdateModelVersion,
} from "@/hooks/models";
import { formatTimestamp } from "@/lib/uc";
import { describeError } from "@/lib/errors";
import { ModelVersionStatus } from "@/gen/uc/v1/model_pb";
import EntityHeader from "@/components/EntityHeader";
import { QueryState } from "@/components/QueryState";
import DescriptionCard from "@/components/DescriptionCard";
import MetaGrid from "@/components/MetaGrid";
import DeleteAction from "@/components/DeleteAction";
import EntityFormDialog from "@/components/EntityFormDialog";
import FormField from "@/components/FormField";
import { Card, CardContent } from "@/components/ui/card";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";

export default function ModelVersionDetails({
  catalog,
  schema,
  model,
  version,
}: {
  catalog: string;
  schema: string;
  model: string;
  version: string;
}) {
  const navigate = useNavigate();
  const fullName = `${catalog}.${schema}.${model}`;
  const { data, isLoading, error } = useGetModelVersion(fullName, version);
  const deleteVersion = useDeleteModelVersion();
  const updateVersion = useUpdateModelVersion();
  const finalizeVersion = useFinalizeModelVersion();
  const parsedVersion = parseModelVersion(version);
  const status = data ? ModelVersionStatus[data.status] : undefined;
  // This UI hint trusts bridge /config; UC remains authoritative if its auth
  // settings disagree with the bridge's.
  const auth = useOptionalAuth();
  const canFinalize =
    !auth?.authEnabled ||
    (!!data?.audit?.createdBy &&
      auth.currentUser?.userName === data.audit.createdBy);
  const modelVersion = {
    model: { catalogName: catalog, schemaName: schema, name: model },
    version: parsedVersion ?? 0n,
  };

  return (
    <div>
      <EntityHeader
        name={`${model} · v${version}`}
        Icon={Box}
        catalog={catalog}
        schema={schema}
        badges={[status].filter(Boolean) as string[]}
        actions={
          parsedVersion ? (
            <>
              <EntityFormDialog
                title="Update model version"
                triggerLabel="Edit comment"
                submitLabel="Save"
                onSubmit={(form) => {
                  const comment = String(form.get("comment"));
                  if (comment === (data?.comment ?? "")) {
                    toast.info("No changes to save.");
                    return Promise.resolve(false);
                  }
                  return updateVersion.mutateAsync({ modelVersion, comment });
                }}
              >
                <FormField id="model-version-edit-comment" label="Comment">
                  <Input
                    id="model-version-edit-comment"
                    name="comment"
                    defaultValue={data?.comment}
                  />
                </FormField>
              </EntityFormDialog>
              {data?.status === ModelVersionStatus.PENDING_REGISTRATION &&
                canFinalize && (
                  <Button
                    size="sm"
                    variant="outline"
                    disabled={finalizeVersion.isPending}
                    onClick={() =>
                      finalizeVersion.mutate(
                        { modelVersion },
                        {
                          onError: (error) =>
                            toast.error(
                              `Finalize failed: ${describeError(error)}`,
                            ),
                        },
                      )
                    }
                  >
                    Finalize
                  </Button>
                )}
              <DeleteAction
                entityName={version}
                entityType="model version"
                onDelete={() => deleteVersion.mutateAsync({ modelVersion })}
                onDeleted={() =>
                  navigate({
                    to: "/catalog/$catalog/$schema/model/$model",
                    params: { catalog, schema, model },
                  })
                }
              />
            </>
          ) : undefined
        }
      />
      <div className="space-y-4 p-6">
        <QueryState
          className="space-y-4"
          isLoading={parsedVersion !== undefined && isLoading}
          error={
            parsedVersion === undefined
              ? new Error(`Invalid model version: ${version}`)
              : error
          }
        >
          <DescriptionCard comment={data?.comment} />
          <Card>
            <CardContent>
              <MetaGrid
                items={[
                  { label: "Model", value: data?.modelName || model },
                  {
                    label: "Version",
                    value:
                      data?.version != null
                        ? `v${data.version}`
                        : `v${version}`,
                  },
                  { label: "Status", value: status || "—" },
                  { label: "Source", value: data?.source || "—" },
                  { label: "Run ID", value: data?.runId || "—" },
                  {
                    label: "Storage location",
                    value: data?.storageLocation || "—",
                  },
                  {
                    label: "Created",
                    value: formatTimestamp(data?.audit?.createdAt),
                  },
                  {
                    label: "Updated",
                    value: formatTimestamp(data?.audit?.updatedAt),
                  },
                ]}
              />
            </CardContent>
          </Card>
        </QueryState>
      </div>
    </div>
  );
}
