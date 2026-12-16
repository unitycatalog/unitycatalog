import { expect, it } from "vitest";
import {
  AssetLinkSchema,
  SnippetFilterSchema,
  SnippetSchema,
} from "@/gen/uc/v1/snippet_pb";

it("exposes only the current snippet, asset link, and list filter fields", () => {
  expect(SnippetSchema.fields.map((field) => field.name)).toEqual([
    "name",
    "body",
    "synonyms",
    "asset_links",
    "source",
    "external_id",
    "source_update_time",
    "content_hash",
    "create_time",
    "domains",
    "display_name",
  ]);
  expect(AssetLinkSchema.fields.map((field) => field.name)).toEqual([
    "category",
    "asset_type",
    "asset_scope_id",
    "asset_id",
  ]);
  expect(SnippetFilterSchema.fields.map((field) => field.name)).toEqual([
    "domain",
    "table",
    "source",
  ]);
});
