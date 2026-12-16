import { useState } from "react";
import { Link } from "@tanstack/react-router";
import { Layers } from "lucide-react";
import { useCreateDomain, useListDomains } from "@/hooks/domains";
import { validateDomainTagKey } from "@/lib/domainTagKey";
import EntityFormDialog from "@/components/EntityFormDialog";
import FormField from "@/components/FormField";
import { Input } from "@/components/ui/input";
import { QueryState } from "@/components/QueryState";
import { Badge } from "@/components/ui/badge";
import { Card, CardContent } from "@/components/ui/card";

// Domains are flat in this version, so the list is sorted by domain ID.
export default function DomainsList() {
  const { data, isLoading, error, refetch } = useListDomains();
  const domains = [...(data?.domains ?? [])].sort((a, b) =>
    a.domainId < b.domainId ? -1 : a.domainId > b.domainId ? 1 : 0,
  );

  return (
    <div className="space-y-4 p-6">
      <div className="flex items-center justify-between">
        <h1 className="text-lg font-semibold">Domains</h1>
        <CreateDomainAction />
      </div>
      <QueryState
        className="space-y-4"
        isLoading={isLoading}
        error={error}
        onRetry={refetch}
      >
        {domains.length === 0 ? (
          <p className="text-sm text-muted-foreground">No domains yet.</p>
        ) : (
          <div className="grid grid-cols-1 gap-3 sm:grid-cols-2 lg:grid-cols-3">
            {domains.map((d) => (
              <Link
                key={d.name}
                to="/domains/$domain"
                params={{ domain: d.domainId }}
              >
                <Card className="transition hover:border-ring hover:shadow-sm">
                  <CardContent>
                    <div className="flex items-center gap-2">
                      <Layers className="h-5 w-5 shrink-0 text-chart-1" />
                      <span className="truncate font-medium">{d.domainId}</span>
                      {d.effectiveDraft && (
                        <Badge variant="secondary">Draft</Badge>
                      )}
                    </div>
                    <p className="mt-2 text-xs text-muted-foreground">
                      Tag key: {d.tagKey}
                    </p>
                  </CardContent>
                </Card>
              </Link>
            ))}
          </div>
        )}
      </QueryState>
    </div>
  );
}

function CreateDomainAction() {
  const [domainId, setDomainId] = useState("");
  const [tagKey, setTagKey] = useState("");
  const [editedTag, setEditedTag] = useState(false);
  const [attempted, setAttempted] = useState(false);
  const tagError = validateDomainTagKey(tagKey);
  const create = useCreateDomain();
  return (
    <EntityFormDialog
      title="Create domain"
      triggerLabel="Create domain"
      onSubmit={async () => {
        setAttempted(true);
        if (tagError) return false;
        await create.mutateAsync({ domainId, tagKey });
        setDomainId("");
        setTagKey("");
        setEditedTag(false);
        setAttempted(false);
      }}
    >
      <FormField id="domain-id" label="Domain ID">
        <Input
          id="domain-id"
          name="domainId"
          required
          maxLength={63}
          value={domainId}
          onChange={(event) => {
            setDomainId(event.target.value);
            if (!editedTag) setTagKey(event.target.value);
          }}
        />
      </FormField>
      <FormField id="domain-tag-key" label="Tag key">
        <Input
          id="domain-tag-key"
          name="tagKey"
          maxLength={256}
          aria-invalid={attempted && !!tagError}
          aria-describedby={
            attempted && tagError ? "domain-tag-key-error" : undefined
          }
          value={tagKey}
          onChange={(event) => {
            setTagKey(event.target.value);
            setEditedTag(true);
          }}
        />
      </FormField>
      {attempted && tagError && (
        <p
          id="domain-tag-key-error"
          role="alert"
          className="text-sm text-destructive"
        >
          {tagError}
        </p>
      )}
    </EntityFormDialog>
  );
}
