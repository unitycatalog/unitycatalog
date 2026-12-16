import { useId, useState } from "react";
import type { Page } from "@/gen/uc/v1/page_pb";
import { useCreatePageAssetLink, useListPages } from "@/hooks/pages";
import { describeError } from "@/lib/errors";
import {
  CLASS_RELATION_CATEGORIES,
  RELATIONSHIP_RELATION_CATEGORIES,
  pageIdOf,
  relationCategoryLabel,
} from "@/lib/typedPages";
import { isHttpUrl } from "@/components/AssetLinkList";
import {
  CatalogAssetPicker,
  type AssetChoice,
} from "@/components/ClassMappingsEditor";
import FormField from "@/components/FormField";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";

// The Relationship menu's value that opens the relationship panel instead of
// adding a link. It never clashes with a category.
const CREATE_NEW = "create-new";

// The targets of a Default or Property page's Related to and Sources links.
const TARGET_TABLE = "table";
const TARGET_PAGE = "page";
const TARGET_URL = "url";

// PageRelationshipRowEditor is a draft row for one new relationship link. Its
// menu adds the page type's precanned relations to Related to and Sources.
// Nothing is written until both selections are made and Save is
// clicked, so Cancel never changes the page.
export default function PageRelationshipRowEditor({
  page,
  onDone,
  onCreateRelationship,
}: {
  page: Page;
  onDone: () => void;
  onCreateRelationship?: () => void;
}) {
  const id = useId();
  const create = useCreatePageAssetLink();
  const [relation, setRelation] = useState<string>();
  const [target, setTarget] = useState<string>();
  const [choice, setChoice] = useState<AssetChoice>();
  const [url, setUrl] = useState("");
  const [error, setError] = useState("");
  const isPrecanned = !!relation && isPrecannedCategory(relation);
  const precanned = precannedTargetOf(page.pageType);
  // Pages are read only for the choices that list them.
  const pages = useListPages(
    isPrecanned && precanned ? { pageType: precanned } : {},
    isPrecanned || target === TARGET_PAGE,
  );
  const menu = relationsOf(page.pageType, !!onCreateRelationship);
  const pageId = pageIdOf(page.name);
  const others = (pages.data?.pages ?? []).filter(
    (item) => item.name !== page.name,
  );
  const urlInvalid = target === TARGET_URL && url !== "" && !isHttpUrl(url);
  const complete = !!relation && !!choice;

  const chooseRelation = (value: string) => {
    if (value === CREATE_NEW) {
      onCreateRelationship?.();
      return;
    }
    setRelation(value);
    setTarget(undefined);
    setChoice(undefined);
    setUrl("");
  };

  // A page is one of the other readable pages of the page's type. The page
  // itself is never a target.
  const pageSelect = (selectId: string, label = "Relevant asset") => (
    <FormField id={selectId} label={label}>
      <Select
        value={choice?.assetId ?? ""}
        onValueChange={(next) =>
          setChoice({ assetType: "ASSET_TYPE_ACCOUNT_PAGE", assetId: next })
        }
      >
        <SelectTrigger id={selectId} aria-label={label} className="w-full">
          <SelectValue placeholder="Choose a page" />
        </SelectTrigger>
        <SelectContent>
          {others.map((item) => (
            <SelectItem key={item.name} value={pageIdOf(item.name)}>
              {item.displayName || pageIdOf(item.name)}
              {item.pageType === "CLASS" && item.domain && (
                <span className="text-muted-foreground">{` · ${item.domain.replace(/^domains\//, "")}`}</span>
              )}
            </SelectItem>
          ))}
        </SelectContent>
      </Select>
    </FormField>
  );

  const save = async () => {
    if (!relation || !choice) return;
    setError("");
    try {
      await create.mutateAsync({
        pageId,
        category: relation,
        assetType: choice.assetType,
        assetId: choice.assetId,
      });
      onDone();
    } catch (err) {
      setError(describeError(err, "Failed to save relationship"));
    }
  };

  return (
    <div role="group" aria-label="New relationship" className="space-y-3">
      <div className="grid grid-cols-2 gap-3">
        <FormField id={`${id}-relation`} label="Relationship">
          <Select value={relation ?? ""} onValueChange={chooseRelation}>
            <SelectTrigger
              id={`${id}-relation`}
              aria-label="Relationship"
              className="w-full"
            >
              <SelectValue placeholder="Choose a relationship" />
            </SelectTrigger>
            <SelectContent>
              {menu.map((item) => (
                <SelectItem key={item.value} value={item.value}>
                  {item.label}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        </FormField>
        {relation && isPrecanned && pageSelect(`${id}-asset`)}
        {relation && !isPrecanned && (
          <FormField id={`${id}-target`} label="Relevant asset">
            <Select
              value={target ?? ""}
              onValueChange={(next) => {
                setTarget(next);
                setChoice(undefined);
                setUrl("");
              }}
            >
              <SelectTrigger
                id={`${id}-target`}
                aria-label="Relevant asset"
                className="w-full"
              >
                <SelectValue placeholder="Choose a target" />
              </SelectTrigger>
              <SelectContent>
                <SelectItem value={TARGET_TABLE}>Table or view</SelectItem>
                <SelectItem value={TARGET_PAGE}>Page</SelectItem>
                <SelectItem value={TARGET_URL}>Web link</SelectItem>
              </SelectContent>
            </Select>
          </FormField>
        )}
      </div>
      {relation && !isPrecanned && target === TARGET_TABLE && (
        <CatalogAssetPicker onChoose={setChoice} />
      )}
      {relation &&
        !isPrecanned &&
        target === TARGET_PAGE &&
        pageSelect(`${id}-page`, "Relevant page")}
      {relation && !isPrecanned && target === TARGET_URL && (
        <FormField id={`${id}-url`} label="Web link">
          <Input
            id={`${id}-url`}
            value={url}
            aria-invalid={urlInvalid}
            onChange={(event) => {
              setUrl(event.target.value);
              setChoice(
                isHttpUrl(event.target.value)
                  ? {
                      assetType: "ASSET_TYPE_EXTERNAL_URL",
                      assetId: event.target.value,
                    }
                  : undefined,
              );
            }}
          />
          {urlInvalid && (
            <p className="text-sm text-destructive">
              Use an absolute http or https address.
            </p>
          )}
        </FormField>
      )}
      {error && (
        <p role="alert" className="text-sm text-destructive">
          {error}
        </p>
      )}
      <div className="flex gap-2">
        <Button
          type="button"
          size="sm"
          disabled={!complete || create.isPending}
          onClick={() => void save()}
        >
          Save
        </Button>
        <Button type="button" size="sm" variant="outline" onClick={onDone}>
          Cancel
        </Button>
      </div>
    </div>
  );
}

// The precanned categories are the class and relationship categories. A link
// to a page of the same type is what they hold.
function isPrecannedCategory(category: string): boolean {
  return (
    (CLASS_RELATION_CATEGORIES as readonly string[]).includes(category) ||
    (RELATIONSHIP_RELATION_CATEGORIES as readonly string[]).includes(category)
  );
}

// precannedTargetOf is the page type a precanned relation may point at: the
// same type as the page. A Default or Property page has none.
function precannedTargetOf(pageType?: string): string | undefined {
  if (pageType === "CLASS" || pageType === "RELATIONSHIP") return pageType;
  return undefined;
}

// relationsOf lists the relations the page's menu offers, in the API's terms.
// The class-only Create new relationship is offered only with a handler.
function relationsOf(
  pageType: string | undefined,
  canCreate: boolean,
): { value: string; label: string }[] {
  const categories =
    pageType === "CLASS"
      ? CLASS_RELATION_CATEGORIES
      : pageType === "RELATIONSHIP"
        ? RELATIONSHIP_RELATION_CATEGORIES
        : [];
  const items = [...categories, "RELATED_ASSETS", "SOURCE"].map((value) => ({
    value,
    label: relationCategoryLabel(value),
  }));
  if (pageType === "CLASS" && canCreate) {
    items.push({ value: CREATE_NEW, label: "Create new relationship" });
  }
  return items;
}
