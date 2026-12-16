import type { MessageInitShape } from "@bufbuild/protobuf";
import { Code, ConnectError } from "@connectrpc/connect";
import {
  CreatePageRequestSchema,
  PageDataMappingSchema,
  UpdatePageRequestSchema,
  type Page,
  type PageSummary,
} from "@/gen/uc/v1/page_pb";
import { utf16Length, utf8Length } from "@/lib/limits";

// The typed-page vocabularies. Each is a list of the values the server
// publishes. A type is open: a value a newer server adds is still a string,
// shown as its raw text and never rejected on read.

export const KNOWN_PAGE_TYPES = [
  "DEFAULT",
  "CLASS",
  "PROPERTY",
  "RELATIONSHIP",
] as const;
export type KnownPageType = (typeof KNOWN_PAGE_TYPES)[number];
export type PageType = KnownPageType | (string & {});

export function isKnownPageType(value: string): value is KnownPageType {
  return (KNOWN_PAGE_TYPES as readonly string[]).includes(value);
}

export const PROPERTY_DATATYPES = [
  "STRING",
  "INT",
  "DECIMAL",
  "FLOAT",
  "BOOLEAN",
  "DATE",
  "DATETIME",
  "URI",
] as const;
export type PropertyDatatype =
  (typeof PROPERTY_DATATYPES)[number] | (string & {});

export const RELATIONSHIP_CARDINALITIES = [
  "MANY_TO_ONE",
  "ONE_TO_ONE",
  "ONE_TO_MANY",
  "MANY_TO_MANY",
] as const;
export type RelationshipCardinality =
  (typeof RELATIONSHIP_CARDINALITIES)[number] | (string & {});

// The asset-link categories between CLASS pages, and between RELATIONSHIP
// pages. Each targets ASSET_TYPE_ACCOUNT_PAGE.
export const CLASS_RELATION_CATEGORIES = [
  "CHILD_OF",
  "EQUIVALENT_TO",
  "REPLACES",
] as const;
export const RELATIONSHIP_RELATION_CATEGORIES = [
  "CHILD_RELATIONSHIP_OF",
  "EQUIVALENT_RELATIONSHIP",
] as const;
// A CLASS page's grounding to a table.
export const DATA_MAPPING_CATEGORY = "DATA_MAPPING" as const;

const RELATION_LABELS: Record<string, string> = {
  CHILD_OF: "Child of",
  EQUIVALENT_TO: "Equivalent to",
  REPLACES: "Replaces",
  CHILD_RELATIONSHIP_OF: "Child relationship of",
  EQUIVALENT_RELATIONSHIP: "Equivalent relationship",
  RELATED_ASSETS: "Related to",
  SOURCE: "Sources",
};

// relationCategoryLabel names a relationship's asset-link category. A category
// this version does not know shows its raw value.
export function relationCategoryLabel(category: string): string {
  return Object.hasOwn(RELATION_LABELS, category)
    ? RELATION_LABELS[category]
    : category;
}

// The typed pages a preview may open in the editor.
export function isCuratedPageType(value?: string): boolean {
  return value === "CLASS" || value === "PROPERTY" || value === "RELATIONSHIP";
}

const TABLE_ASSET_TYPE = "ASSET_TYPE_UC_TABLE";

// Server limits for typed fields. Axioms count UTF-8 bytes; a column counts
// server string units, like a page name.
export const AXIOMS_MAX_BYTES = 65536;
export const COLUMN_MAX_UNITS = 255;

const PAGE_TYPE_LABELS: Record<KnownPageType, string> = {
  DEFAULT: "Default",
  CLASS: "Class",
  PROPERTY: "Property",
  RELATIONSHIP: "Relationship",
};

const DATATYPE_LABELS: Record<(typeof PROPERTY_DATATYPES)[number], string> = {
  STRING: "String",
  INT: "Int",
  DECIMAL: "Decimal",
  FLOAT: "Float",
  BOOLEAN: "Boolean",
  DATE: "Date",
  DATETIME: "DateTime",
  URI: "URI",
};

const CARDINALITY_LABELS: Record<
  (typeof RELATIONSHIP_CARDINALITIES)[number],
  string
> = {
  MANY_TO_ONE: "Many to one",
  ONE_TO_ONE: "One to one",
  ONE_TO_MANY: "One to many",
  MANY_TO_MANY: "Many to many",
};

export function pageTypeLabel(value: string): string {
  return isKnown(PAGE_TYPE_LABELS, value) ? PAGE_TYPE_LABELS[value] : value;
}

export function datatypeLabel(value?: string): string {
  if (!value) return "";
  return isKnown(DATATYPE_LABELS, value) ? DATATYPE_LABELS[value] : value;
}

export function cardinalityLabel(value?: string): string {
  if (!value) return "";
  return isKnown(CARDINALITY_LABELS, value) ? CARDINALITY_LABELS[value] : value;
}

function isKnown<T extends Record<string, string>>(
  labels: T,
  value: string,
): value is Extract<keyof T, string> {
  return Object.hasOwn(labels, value);
}

// pageIdOf returns the bare ID of a page resource name, pages/{page_id}; a
// bare ID is returned unchanged.
export function pageIdOf(name: string): string {
  return name.replace(/^pages\//, "");
}

// mappingColumnLabel is the column of a table mapping, or a dash when absent.
// A column is never shown without its mapping.
export function mappingColumnLabel(page: {
  dataMapping?: { assetId?: string; assetType?: string };
  column?: string;
}): string {
  const mapping = page.dataMapping;
  if (!mapping?.assetId) return "—";
  return page.column || "—";
}

// pageContextLabel is the class context shown beside a property's or
// relationship's name outside its class page, after the name: " · Customer",
// or " · Customer → Order". It is undefined for DEFAULT and CLASS pages, whose
// class is the row's own context, for a type this version does not know, and
// while the class names are loading or failed, so rows show the name alone and
// never flicker through "Unavailable class". A reference that is absent on
// read, or that names a class outside the readable list, shows as
// "Unavailable class"; a guessed or cached name is never shown.
export function pageContextLabel(
  page: Pick<PageSummary, "pageType" | "appliesTo" | "origin" | "destination">,
  classNames: Map<string, string> | undefined,
): string | undefined {
  if (!classNames) return undefined;
  if (page.pageType === "PROPERTY") {
    return ` · ${classNameOf(page.appliesTo, classNames)}`;
  }
  if (page.pageType === "RELATIONSHIP") {
    return ` · ${classNameOf(page.origin, classNames)} → ${classNameOf(
      page.destination,
      classNames,
    )}`;
  }
  return undefined;
}

// Only use names from the current readable class list, never a guessed name.
// ALREADY_EXISTS on page updates is the published-name collision.
export function pageCollisionMessage(
  error: unknown,
  page: {
    pageType: string;
    displayName: string;
    appliesTo?: string;
    origin?: string;
    destination?: string;
  },
  classNames: Map<string, string> | undefined,
): string | undefined {
  if (
    !(error instanceof ConnectError) ||
    error.code !== Code.AlreadyExists ||
    !classNames
  )
    return undefined;
  const name = (reference?: string) =>
    reference ? classNames.get(reference) : undefined;
  if (page.pageType === "PROPERTY") {
    const className = name(page.appliesTo);
    return className
      ? `${className} already has a property named ${page.displayName.trim()}.`
      : undefined;
  }
  if (page.pageType === "RELATIONSHIP") {
    const origin = name(page.origin);
    const destination = name(page.destination);
    return origin && destination
      ? `${origin} → ${destination} already has a relationship named ${page.displayName.trim()}.`
      : undefined;
  }
  return undefined;
}

const UNAVAILABLE_CLASS = "Unavailable class";

function classNameOf(
  reference: string | undefined,
  classNames: Map<string, string>,
): string {
  return (reference && classNames.get(reference)) || UNAVAILABLE_CLASS;
}

// compareProperties orders properties by their data-mapping asset full name,
// with mapped rows first. Ties break by display name, then page name, so two
// rows with the same asset and name keep a fixed order.
export function compareProperties(a: PageSummary, b: PageSummary): number {
  const assetA = a.dataMapping?.assetId ?? "";
  const assetB = b.dataMapping?.assetId ?? "";
  if (assetA !== assetB) {
    if (!assetA) return 1;
    if (!assetB) return -1;
    return compareCodeUnits(assetA, assetB);
  }
  return (
    a.displayName.localeCompare(b.displayName, "en") ||
    compareCodeUnits(a.name, b.name)
  );
}

function compareCodeUnits(a: string, b: string): number {
  if (a === b) return 0;
  return a < b ? -1 : 1;
}

export type PageDataMappingInit = MessageInitShape<
  typeof PageDataMappingSchema
>;

// PageValues is the editor's state: the fields every page has, then the typed
// fields. A typed field is only ever set on the page type that carries it.
export type PageValues = {
  displayName: string;
  description: string;
  synonyms: string[];
  body: string;
  domain: string;
  pageType: string;
  datatype?: string;
  appliesTo?: string;
  dataMapping?: PageDataMappingInit;
  column?: string;
  origin?: string;
  destination?: string;
  cardinality?: string;
  axioms?: string;
};

// pageToValues reads a saved page into editor values. A mapping the server
// omitted (unreadable asset) stays absent, so it is never sent as a clear.
export function pageToValues(page: Page): PageValues {
  const mapping = page.dataMapping;
  return {
    displayName: page.displayName,
    description: page.description,
    synonyms: [...page.synonyms],
    body: page.body,
    domain: page.domain,
    pageType: page.pageType,
    datatype: page.datatype,
    appliesTo: page.appliesTo,
    dataMapping: mapping?.assetId
      ? { assetType: mapping.assetType, assetId: mapping.assetId }
      : undefined,
    column: page.column,
    origin: page.origin,
    destination: page.destination,
    cardinality: page.cardinality,
    axioms: page.axioms,
  };
}

const NO_TYPED_FIELDS = {
  datatype: undefined,
  appliesTo: undefined,
  dataMapping: undefined,
  column: undefined,
  origin: undefined,
  destination: undefined,
  cardinality: undefined,
  axioms: undefined,
} as const;

// withPageType changes the type and drops every typed field, since each type
// carries its own fields.
export function withPageType(values: PageValues, pageType: string): PageValues {
  return { ...values, ...NO_TYPED_FIELDS, pageType };
}

// typedFieldsValid reports whether the typed fields of the page's type can be
// saved. A type this version does not know has none to check. In edit mode,
// `original` is the saved page's values: a reference that is absent on read
// (its target is unreadable, pending or dropped) then only needs a value once
// the user changes it, and the update never sends it unchanged.
export function typedFieldsValid(
  values: PageValues,
  original?: PageValues,
): boolean {
  switch (values.pageType) {
    case "CLASS":
      return values.description.trim() !== "";
    case "PROPERTY":
      return (
        !!values.datatype &&
        referenceValid(values.appliesTo, original, "appliesTo") &&
        (!values.dataMapping ||
          values.dataMapping.assetType === TABLE_ASSET_TYPE ||
          (original !== undefined &&
            sameTypedValue(values.dataMapping, original.dataMapping))) &&
        utf16Length(values.column ?? "") <= COLUMN_MAX_UNITS
      );
    case "RELATIONSHIP":
      return (
        referenceValid(values.origin, original, "origin") &&
        referenceValid(values.destination, original, "destination") &&
        utf8Length(values.axioms ?? "") <= AXIOMS_MAX_BYTES
      );
    default:
      return true;
  }
}

// A reference is required on write. A saved page can read without one, which
// is not the user's clear: an unchanged absent reference stays absent, while a
// new page, or a changed reference, needs a real class.
function referenceValid(
  value: string | undefined,
  original: PageValues | undefined,
  key: "appliesTo" | "origin" | "destination",
): boolean {
  if (value) return true;
  return original !== undefined && value === original[key];
}

type CreateInput = MessageInitShape<typeof CreatePageRequestSchema>;

// createPageInput is the create request for the values. It carries only the
// fields of the selected type, and omits every blank optional field.
export function createPageInput(values: PageValues): CreateInput {
  const input: CreateInput = {
    domain: values.domain,
    displayName: values.displayName,
    body: values.body.trim() ? values.body : undefined,
    synonyms: values.synonyms,
    description: values.description.trim() ? values.description : undefined,
  };
  switch (values.pageType) {
    case "CLASS":
      return { ...input, pageType: "CLASS" };
    case "PROPERTY":
      return {
        ...input,
        pageType: "PROPERTY",
        ...propertyCreateFields(values),
      };
    case "RELATIONSHIP":
      return {
        ...input,
        pageType: "RELATIONSHIP",
        origin: values.origin,
        destination: values.destination,
        cardinality: values.cardinality || undefined,
        axioms: values.axioms || undefined,
      };
    default:
      return input;
  }
}

function propertyCreateFields(
  values: PageValues,
): Pick<CreateInput, "datatype" | "appliesTo" | "dataMapping" | "column"> {
  const mapping = values.dataMapping;
  return {
    datatype: values.datatype || undefined,
    appliesTo: values.appliesTo || undefined,
    dataMapping: mapping,
    column:
      mapping?.assetType === TABLE_ASSET_TYPE
        ? values.column || undefined
        : undefined,
  };
}

type UpdateInput = MessageInitShape<typeof UpdatePageRequestSchema>;

// The typed fields each type may change, in the order their changes are sent.
type TypedKey =
  | "datatype"
  | "appliesTo"
  | "dataMapping"
  | "column"
  | "origin"
  | "destination"
  | "cardinality"
  | "axioms";
const TYPED_KEYS_BY_TYPE: Partial<Record<string, readonly TypedKey[]>> = {
  PROPERTY: ["datatype", "appliesTo", "dataMapping", "column"],
  RELATIONSHIP: ["origin", "destination", "cardinality", "axioms"],
};
// The typed fields an update can clear, with their clear_fields names.
const CLEAR_NAMES: Partial<Record<TypedKey, string>> = {
  dataMapping: "data_mapping",
  column: "column",
  cardinality: "cardinality",
  axioms: "axioms",
};

// updatePageInput is the update for a saved page. It names the page, then only
// the fields that changed, and clears a typed field the values emptied. The
// display name is sent only when this edit changed it, so a concurrent rename
// is not overwritten; an update with nothing else to send carries it instead.
// It never carries the type or the domain.
export function updatePageInput(
  original: Page,
  values: PageValues,
): UpdateInput {
  const before = pageToValues(original);
  const input: UpdateInput = { pageId: pageIdOf(original.name) };
  if (values.displayName !== before.displayName) {
    input.displayName = values.displayName;
  }
  if (values.body !== before.body) input.body = values.body;
  if (values.description !== before.description) {
    input.description = values.description;
  }
  if (!sameStrings(values.synonyms, before.synonyms)) {
    input.synonyms = { values: values.synonyms };
  }
  const clearFields: string[] = [];
  const mappingChanged = !sameTypedValue(
    before.dataMapping,
    values.dataMapping,
  );
  for (const key of TYPED_KEYS_BY_TYPE[before.pageType] ?? []) {
    if (key === "column" && mappingChanged) {
      if (values.dataMapping?.assetType === TABLE_ASSET_TYPE && values.column) {
        input.column = values.column;
      } else if (before.column) {
        clearFields.push("column");
      }
      continue;
    }
    if (sameTypedValue(before[key], values[key])) continue;
    if (isEmptyTyped(values[key])) {
      const name = CLEAR_NAMES[key];
      if (name) clearFields.push(name);
    } else {
      Object.assign(input, { [key]: values[key] });
    }
  }
  if (clearFields.length > 0) input.clearFields = clearFields;
  if (Object.keys(input).length === 1) input.displayName = values.displayName;
  return input;
}

function sameStrings(a: string[], b: string[]): boolean {
  return a.length === b.length && a.every((item, i) => item === b[i]);
}

function isEmptyTyped(value: unknown): boolean {
  return value === undefined || value === "";
}

function sameTypedValue(a: unknown, b: unknown): boolean {
  const none = (value: unknown) => (isEmptyTyped(value) ? undefined : value);
  return JSON.stringify(none(a)) === JSON.stringify(none(b));
}
