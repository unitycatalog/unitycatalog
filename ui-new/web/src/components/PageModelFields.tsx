import { useId, useState, type ReactNode } from "react";
import type { PageSummary } from "@/gen/uc/v1/page_pb";
import { useMappingColumns } from "@/hooks/mappingColumns";
import { useListPageAssetLinks, useListPages } from "@/hooks/pages";
import { utf8Length } from "@/lib/limits";
import {
  AXIOMS_MAX_BYTES,
  DATA_MAPPING_CATEGORY,
  KNOWN_PAGE_TYPES,
  PROPERTY_DATATYPES,
  RELATIONSHIP_CARDINALITIES,
  cardinalityLabel,
  datatypeLabel,
  isKnownPageType,
  pageIdOf,
  pageTypeLabel,
  withPageType,
  type PageDataMappingInit,
  type PageValues,
} from "@/lib/typedPages";
import FormField from "@/components/FormField";
import { Textarea } from "@/components/ui/textarea";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";

// Select values that stand for "no choice". They never clash with a resource
// name, a cardinality or an encoded mapping.
const NO_MAPPING = "none";
const NO_COLUMN = "none";
const NO_CARDINALITY = "none";

// A reference that is absent on read (its target is unreadable, pending or
// dropped) is shown as this choice in edit mode, until the user picks a class.
// It is disabled: it is the page's state, not a choice, so picking it can
// never send an absent reference as a value.
const ABSENT_REFERENCE = "absent-on-read";
const ABSENT_REFERENCE_CHOICE: Choice = {
  value: ABSENT_REFERENCE,
  label: "Unavailable class",
  disabled: true,
};

type Choice = {
  value: string;
  label: string;
  context?: string;
  disabled?: boolean;
};

// PageModelFields holds the modeling controls of the page editor: the type,
// and the fields of the type. Choices come from the selector hooks. A saved
// value the choices no longer list stays selectable, so it is shown and never
// replaced by a choice the user did not make.
export default function PageModelFields({
  values,
  onChange,
  mode,
  fixedType,
  followDomain = false,
  disabled,
}: {
  values: PageValues;
  onChange: (values: PageValues) => void;
  mode: "create" | "edit";
  fixedType?: "PROPERTY" | "RELATIONSHIP";
  // Whether a chosen class also sets the page's domain.
  followDomain?: boolean;
  disabled: boolean;
}) {
  const id = useId();
  const [advancedOn, setAdvancedOn] = useState(false);
  // PageEditor applies fixedType to the values, so the value is the type.
  const type = values.pageType;
  const known = isKnownPageType(type);
  const creating = mode === "create";
  const advanced = advancedOn || type !== "DEFAULT";
  const typeDisabled = disabled || mode === "edit" || fixedType !== undefined;
  // Only a property or a relationship reads class choices.
  const needsClasses =
    known && (type === "PROPERTY" || type === "RELATIONSHIP");
  const classes = useListPages({ pageType: "CLASS" }, needsClasses);
  const mappings = useListPageAssetLinks(
    type === "PROPERTY" && values.appliesTo ? pageIdOf(values.appliesTo) : "",
    DATA_MAPPING_CATEGORY,
  );
  const columns = useMappingColumns(
    type === "PROPERTY" ? values.dataMapping : undefined,
  );
  const fieldsDisabled = disabled || !known;
  const classChoices = needsClasses ? classChoicesOf(classes) : [];
  const classDisabled = fieldsDisabled || !!classes.error;
  // The domain a chosen class brings with it, when the domain follows the class.
  const followedDomain = (name: string): Partial<PageValues> => {
    const domain = followDomain ? domainOfClass(classes, name) : undefined;
    return domain ? { domain } : {};
  };
  const currentMappingKey = values.dataMapping
    ? mappingKey(values.dataMapping)
    : NO_MAPPING;
  // isAbsent reports the edit-mode state where the picker's reference is
  // absent on read; the disabled entry stands in for it until the user picks
  // a class. A reference that is present is shown through its own entry
  // (withCurrent), never through this one.
  const isAbsent = (reference: string | undefined) => !creating && !reference;

  return (
    <div className="space-y-4">
      {creating && !fixedType && (
        <div className="space-y-1.5">
          <label className="flex items-center gap-2 text-sm">
            <input
              type="checkbox"
              checked={advanced}
              disabled={disabled || type !== "DEFAULT"}
              onChange={(event) => setAdvancedOn(event.target.checked)}
            />
            Advanced modeling
          </label>
          {type !== "DEFAULT" && (
            <p className="text-sm text-muted-foreground">
              Set the type to Default to turn off advanced modeling.
            </p>
          )}
        </div>
      )}
      {(!creating || advanced || fixedType !== undefined) && (
        <FormField id={`${id}-type`} label="Type">
          <Select
            value={type}
            onValueChange={(next) => onChange(withPageType(values, next))}
            disabled={typeDisabled}
          >
            <SelectTrigger
              id={`${id}-type`}
              aria-label="Type"
              className="w-full"
            >
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              {(fixedType ? [fixedType] : KNOWN_PAGE_TYPES).map((option) => (
                <SelectItem key={option} value={option}>
                  {pageTypeLabel(option)}
                </SelectItem>
              ))}
              {!known && <SelectItem value={type}>{type}</SelectItem>}
            </SelectContent>
          </Select>
          {mode === "edit" && (
            <p className="text-sm text-muted-foreground">
              Type cannot be changed after the page is saved.
            </p>
          )}
        </FormField>
      )}
      {creating && type === "CLASS" && (
        <p className="text-sm text-muted-foreground">
          Save the class to add data mappings.
        </p>
      )}
      {!known && (
        <p className="text-sm text-muted-foreground">
          This version cannot edit the model of this page type.
        </p>
      )}
      {known && type === "PROPERTY" && (
        <>
          <ChoiceField
            id={`${id}-datatype`}
            label="Datatype"
            placeholder="Select a datatype"
            hint={<Hint>Choose the kind of value this property holds.</Hint>}
            value={values.datatype}
            choices={withCurrent(
              PROPERTY_DATATYPES.map((value) => ({
                value,
                label: datatypeLabel(value),
              })),
              values.datatype,
              values.datatype ?? "",
            )}
            disabled={fieldsDisabled}
            onValueChange={(datatype) => onChange({ ...values, datatype })}
          />
          <ChoiceField
            id={`${id}-applies`}
            label="Applies to"
            placeholder="Select a class"
            value={
              values.appliesTo ?? (!creating ? ABSENT_REFERENCE : undefined)
            }
            choices={[
              ...(isAbsent(values.appliesTo) ? [ABSENT_REFERENCE_CHOICE] : []),
              ...withCurrent(
                classChoices,
                values.appliesTo,
                "Unavailable class",
                classes.isLoading,
              ),
            ]}
            disabled={classDisabled}
            hint={
              classes.error ? (
                <Unavailable what="Classes" />
              ) : (
                <Hint>Choose the class this property describes.</Hint>
              )
            }
            onValueChange={(appliesTo) => {
              if (appliesTo === values.appliesTo) return;
              onChange({
                ...values,
                ...followedDomain(appliesTo),
                appliesTo,
                dataMapping: undefined,
                column: undefined,
              });
            }}
          />
          <ChoiceField
            id={`${id}-mapping`}
            label="Data mapping"
            placeholder="Select a table"
            value={values.dataMapping ? currentMappingKey : undefined}
            choices={withCurrent(
              [
                { value: NO_MAPPING, label: "No data mapping" },
                ...(mappings.data?.assetLinks ?? [])
                  .filter((link) => link.assetType === "ASSET_TYPE_UC_TABLE")
                  .map((link) => ({
                    value: mappingKey(link),
                    label: link.assetId,
                  })),
              ],
              values.dataMapping ? currentMappingKey : undefined,
              values.dataMapping?.assetId ?? "",
              mappings.isLoading,
            )}
            disabled={
              fieldsDisabled ||
              !values.appliesTo ||
              mappings.isLoading ||
              !!mappings.error
            }
            hint={
              mappings.error ? (
                <Unavailable what="Data mappings" />
              ) : (
                <Hint>
                  {values.appliesTo
                    ? "Choose an optional mapping from the class."
                    : "Choose a class before selecting a data mapping."}
                </Hint>
              )
            }
            onValueChange={(key) => {
              if (key === currentMappingKey) return;
              onChange({
                ...values,
                dataMapping:
                  key === NO_MAPPING ? undefined : parseMappingKey(key),
                column: undefined,
              });
            }}
          />
          {(!values.dataMapping ||
            values.dataMapping.assetType === "ASSET_TYPE_UC_TABLE") && (
            <ChoiceField
              id={`${id}-column`}
              label="Column mapping"
              placeholder="Select a column"
              value={values.column}
              choices={withCurrent(
                [
                  { value: NO_COLUMN, label: "No column" },
                  ...(columns.data ?? []).map((column) => ({
                    value: column.name,
                    label: column.name,
                  })),
                ],
                values.column,
                values.column ?? "",
                columns.isLoading,
              )}
              disabled={
                fieldsDisabled ||
                !values.dataMapping ||
                columns.isLoading ||
                !!columns.error
              }
              hint={
                columns.error ? (
                  <Unavailable what="Columns" />
                ) : (
                  <Hint>
                    {values.dataMapping
                      ? "Choose an optional column from the table."
                      : "Choose a data mapping before selecting a column."}
                  </Hint>
                )
              }
              onValueChange={(column) =>
                onChange({
                  ...values,
                  column: column === NO_COLUMN ? undefined : column,
                })
              }
            />
          )}
        </>
      )}
      {known && type === "RELATIONSHIP" && (
        <>
          <ChoiceField
            id={`${id}-origin`}
            label="Origin"
            placeholder="Select a class"
            value={values.origin ?? (!creating ? ABSENT_REFERENCE : undefined)}
            choices={[
              ...(isAbsent(values.origin) ? [ABSENT_REFERENCE_CHOICE] : []),
              ...withCurrent(
                classChoices,
                values.origin,
                "Unavailable class",
                classes.isLoading,
              ),
            ]}
            disabled={classDisabled}
            hint={
              classes.error ? (
                <Unavailable what="Classes" />
              ) : (
                <Hint>Choose the class where this relationship starts.</Hint>
              )
            }
            onValueChange={(origin) =>
              onChange({ ...values, ...followedDomain(origin), origin })
            }
          />
          <ChoiceField
            id={`${id}-destination`}
            label="Destination"
            placeholder="Select a class"
            value={
              values.destination ?? (!creating ? ABSENT_REFERENCE : undefined)
            }
            choices={[
              ...(isAbsent(values.destination)
                ? [ABSENT_REFERENCE_CHOICE]
                : []),
              ...withCurrent(
                classChoices,
                values.destination,
                "Unavailable class",
                classes.isLoading,
              ),
            ]}
            disabled={classDisabled}
            hint={
              classes.error ? (
                <Unavailable what="Classes" />
              ) : (
                <Hint>Choose the class this relationship reaches.</Hint>
              )
            }
            onValueChange={(destination) =>
              onChange({ ...values, destination })
            }
          />
          <details className="text-sm">
            <summary className="cursor-pointer font-semibold">Advanced</summary>
            <div className="mt-3 space-y-4">
              <ChoiceField
                id={`${id}-cardinality`}
                label="Cardinality"
                placeholder="Select a cardinality"
                hint={<Hint>Choose how many instances can be connected.</Hint>}
                value={values.cardinality}
                choices={withCurrent(
                  [
                    { value: NO_CARDINALITY, label: "No cardinality" },
                    ...RELATIONSHIP_CARDINALITIES.map((value) => ({
                      value,
                      label: cardinalityLabel(value),
                    })),
                  ],
                  values.cardinality,
                  values.cardinality ?? "",
                )}
                disabled={fieldsDisabled}
                onValueChange={(cardinality) =>
                  onChange({
                    ...values,
                    cardinality:
                      cardinality === NO_CARDINALITY ? undefined : cardinality,
                  })
                }
              />
              <FormField id={`${id}-axioms`} label="Axioms">
                <Textarea
                  id={`${id}-axioms`}
                  rows={8}
                  className="font-mono text-xs"
                  disabled={fieldsDisabled}
                  aria-invalid={
                    utf8Length(values.axioms ?? "") > AXIOMS_MAX_BYTES
                  }
                  value={values.axioms ?? ""}
                  onChange={(event) =>
                    onChange({ ...values, axioms: event.target.value })
                  }
                />
                {utf8Length(values.axioms ?? "") > AXIOMS_MAX_BYTES && (
                  <p className="text-sm text-destructive">
                    Axioms must be at most 65,536 bytes of UTF-8.
                  </p>
                )}
              </FormField>
            </div>
          </details>
        </>
      )}
    </div>
  );
}

function ChoiceField({
  id,
  label,
  value,
  choices,
  disabled,
  hint,
  placeholder,
  onValueChange,
}: {
  id: string;
  label: string;
  value: string | undefined;
  choices: Choice[];
  disabled: boolean;
  hint?: ReactNode;
  placeholder?: string;
  onValueChange: (value: string) => void;
}) {
  return (
    <FormField id={id} label={label}>
      <Select
        value={value ?? ""}
        onValueChange={onValueChange}
        disabled={disabled}
      >
        <SelectTrigger id={id} aria-label={label} className="w-full">
          <SelectValue placeholder={placeholder} />
        </SelectTrigger>
        <SelectContent>
          {choices.map((choice) => (
            <SelectItem
              key={choice.value}
              value={choice.value}
              disabled={choice.disabled}
            >
              {choice.label}
              {choice.context && (
                <span className="text-muted-foreground">{` · ${choice.context}`}</span>
              )}
            </SelectItem>
          ))}
        </SelectContent>
      </Select>
      {hint}
    </FormField>
  );
}

function Hint({ children }: { children: ReactNode }) {
  return <p className="text-sm text-muted-foreground">{children}</p>;
}

function Unavailable({ what }: { what: string }) {
  return (
    <p className="text-sm text-muted-foreground">{what} could not be loaded.</p>
  );
}

// withCurrent keeps a saved value selectable when the choices do not hold it,
// so an unreadable or removed value stays shown and is not replaced. It adds
// nothing while the choices are still loading.
function withCurrent(
  choices: Choice[],
  current: string | undefined,
  fallbackLabel: string,
  loading = false,
): Choice[] {
  if (
    !current ||
    loading ||
    choices.some((choice) => choice.value === current)
  ) {
    return choices;
  }
  return [...choices, { value: current, label: fallbackLabel }];
}

// domainOfClass is the domain of a class in the choices.
function domainOfClass(
  classes: { data?: { pages: PageSummary[] } },
  name: string,
): string | undefined {
  return classes.data?.pages.find((page) => page.name === name)?.domain;
}

function classChoicesOf(classes: {
  data?: { pages: PageSummary[] };
}): Choice[] {
  return (classes.data?.pages ?? []).map((page) => ({
    value: page.name,
    label: page.displayName || pageIdOf(page.name),
    context: page.domain.replace(/^domains\//, ""),
  }));
}

// A mapping is one choice: its asset type and full name, encoded so a table and
// other choices stay apart.
function mappingKey(mapping: { assetType?: string; assetId?: string }): string {
  return JSON.stringify([mapping.assetType ?? "", mapping.assetId ?? ""]);
}

function parseMappingKey(key: string): PageDataMappingInit {
  const [assetType, assetId] = JSON.parse(key) as [string, string];
  return { assetType, assetId };
}
