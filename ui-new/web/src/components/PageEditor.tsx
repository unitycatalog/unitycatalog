import { useEffect, useId, useRef, useState, type FormEvent } from "react";
import type { Domain } from "@/gen/uc/v1/domain_pb";
import {
  PAGE_BODY_MAX_BYTES,
  PAGE_DESCRIPTION_MAX_UNITS,
  PAGE_NAME_MAX_UNITS,
  PAGE_SYNONYMS_MAX,
  SYNONYM_MAX_UNITS,
  utf16Length,
  utf8Length,
} from "@/lib/limits";
import FormField from "@/components/FormField";
import PageModelFields from "@/components/PageModelFields";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Textarea } from "@/components/ui/textarea";
import { describeError } from "@/lib/errors";
import {
  pageCollisionMessage,
  typedFieldsValid,
  type PageValues,
} from "@/lib/typedPages";
import { useClassNames } from "@/hooks/pageModel";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";

export type { PageValues } from "@/lib/typedPages";

// Omitting domains makes the domain immutable while editing an existing page.
// The type is chosen when a page is created, and is locked once it is saved.
export default function PageEditor({
  initialValues,
  mode,
  fixedType,
  domains,
  followClassDomain = false,
  onSave,
  onCancel,
}: {
  initialValues: PageValues;
  mode: "create" | "edit";
  fixedType?: "PROPERTY" | "RELATIONSHIP";
  domains?: Domain[];
  // Choosing a class moves the domain until the user picks another domain.
  followClassDomain?: boolean;
  onSave: (values: PageValues) => Promise<unknown>;
  onCancel?: () => void;
}) {
  const id = useId();
  const nameRef = useRef<HTMLInputElement>(null);
  const alertRef = useRef<HTMLParagraphElement>(null);
  // The fixed type is applied once, here, so validation, the fields shown and
  // the request all read the same page type.
  const [values, setValues] = useState<PageValues>(() =>
    fixedType ? { ...initialValues, pageType: fixedType } : initialValues,
  );
  const classNames = useClassNames(
    mode === "edit" &&
      (values.pageType === "PROPERTY" || values.pageType === "RELATIONSHIP"),
  );
  const [synonyms, setSynonyms] = useState(initialValues.synonyms.join("\n"));
  const [saving, setSaving] = useState(false);
  const [domainPicked, setDomainPicked] = useState(false);
  const [error, setError] = useState("");
  const inFlight = useRef(false);
  // The editor mounts when editing starts (or a new page opens); start the
  // keyboard user on its first field instead of dropping focus on <body>.
  useEffect(() => {
    nameRef.current?.focus();
  }, []);
  // Disabling the Save button mid-request drops focus on <body> in real
  // browsers, so a failed save has to put focus back once the error renders.
  useEffect(() => {
    if (error && !saving) alertRef.current?.focus();
  }, [error, saving]);
  const parsedSynonyms = synonyms
    .split("\n")
    .filter((synonym) => synonym.length > 0);
  const nameLength = utf16Length(values.displayName);
  const bodyBytes = utf8Length(values.body);
  const longSynonym = parsedSynonyms.find(
    (s) => utf16Length(s) > SYNONYM_MAX_UNITS,
  );
  const valid =
    !!values.displayName.trim() &&
    nameLength <= PAGE_NAME_MAX_UNITS &&
    !!values.domain &&
    utf16Length(values.description) <= PAGE_DESCRIPTION_MAX_UNITS &&
    bodyBytes <= PAGE_BODY_MAX_BYTES &&
    parsedSynonyms.length <= PAGE_SYNONYMS_MAX &&
    !longSynonym &&
    // In edit mode the saved page's values say which references were absent
    // on read, so an unchanged one does not block saving other fields.
    typedFieldsValid(values, mode === "edit" ? initialValues : undefined);

  const save = async (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    if (!valid || inFlight.current) return;
    inFlight.current = true;
    setSaving(true);
    setError("");
    try {
      await onSave({ ...values, synonyms: parsedSynonyms });
    } catch (err) {
      setError(
        (mode === "edit" && pageCollisionMessage(err, values, classNames)) ||
          describeError(err, "Failed to save page"),
      );
    } finally {
      inFlight.current = false;
      setSaving(false);
    }
  };

  return (
    <form onSubmit={save} className="max-w-3xl space-y-4">
      <fieldset disabled={saving} className="space-y-4">
        <FormField id={`${id}-name`} label="Name">
          <Input
            ref={nameRef}
            id={`${id}-name`}
            value={values.displayName}
            aria-invalid={nameLength > PAGE_NAME_MAX_UNITS}
            onChange={(e) =>
              setValues({ ...values, displayName: e.target.value })
            }
          />
          {nameLength > PAGE_NAME_MAX_UNITS && (
            <p className="text-sm text-destructive">
              Name must be at most 200 characters.
            </p>
          )}
        </FormField>
        <FormField id={`${id}-description`} label="Description">
          <Input
            id={`${id}-description`}
            maxLength={4096}
            value={values.description}
            onChange={(e) =>
              setValues({ ...values, description: e.target.value })
            }
          />
          {values.pageType === "CLASS" && !values.description.trim() && (
            <p className="text-sm text-muted-foreground">
              A class needs a description.
            </p>
          )}
        </FormField>
        <FormField id={`${id}-synonyms`} label="Synonyms (one per line)">
          <Textarea
            id={`${id}-synonyms`}
            rows={3}
            value={synonyms}
            onChange={(e) => setSynonyms(e.target.value)}
          />
          {parsedSynonyms.length > PAGE_SYNONYMS_MAX && (
            <p className="text-sm text-destructive">Use at most 50 synonyms.</p>
          )}
          {longSynonym && (
            <p className="text-sm text-destructive">
              Each synonym must be at most 200 characters.
            </p>
          )}
        </FormField>
        <FormField id={`${id}-body`} label="Body">
          <Textarea
            id={`${id}-body`}
            rows={14}
            maxLength={1048576}
            className="max-h-96 overflow-y-auto"
            aria-invalid={bodyBytes > PAGE_BODY_MAX_BYTES}
            value={values.body}
            onChange={(e) => setValues({ ...values, body: e.target.value })}
          />
          {bodyBytes > PAGE_BODY_MAX_BYTES && (
            <p className="text-sm text-destructive">
              Body must be at most 1 MiB of UTF-8.
            </p>
          )}
        </FormField>
        {!domains && followClassDomain && (
          <div className="space-y-1.5 text-sm">
            <p className="font-medium">Domain</p>
            <p>{values.domain}</p>
          </div>
        )}
        {domains && (
          <FormField id={`${id}-domain`} label="Domain">
            <Select
              value={values.domain}
              onValueChange={(domain) => {
                setDomainPicked(true);
                setValues({ ...values, domain });
              }}
              disabled={saving}
            >
              <SelectTrigger
                id={`${id}-domain`}
                aria-label="Domain"
                className="w-full"
              >
                <SelectValue placeholder="Choose a domain" />
              </SelectTrigger>
              <SelectContent>
                {[...domains]
                  .sort((a, b) => a.domainId.localeCompare(b.domainId))
                  .map((domain) => (
                    <SelectItem key={domain.name} value={domain.name}>
                      {domain.domainId}
                    </SelectItem>
                  ))}
              </SelectContent>
            </Select>
          </FormField>
        )}
        <PageModelFields
          values={values}
          onChange={setValues}
          mode={mode}
          fixedType={fixedType}
          followDomain={followClassDomain && !domainPicked}
          disabled={saving}
        />
      </fieldset>
      {error && (
        <p
          ref={alertRef}
          role="alert"
          tabIndex={-1}
          className="text-sm text-destructive"
        >
          {error}
        </p>
      )}
      <div className="flex gap-2">
        <Button type="submit" disabled={!valid || saving} aria-busy={saving}>
          Save
        </Button>
        {onCancel && (
          <Button
            type="button"
            variant="outline"
            disabled={saving}
            onClick={onCancel}
          >
            Cancel
          </Button>
        )}
      </div>
    </form>
  );
}
