import { describe, expect, it } from "vitest";
import { buildKnowledgeFilter, escapeFilterValue } from "@/lib/knowledgeFilter";

describe("buildKnowledgeFilter", () => {
  it("renders one quoted clause", () => {
    expect(buildKnowledgeFilter({ table: "main.default.events" })).toBe(
      'table = "main.default.events"',
    );
  });

  it("joins clauses with AND in the order given", () => {
    expect(
      buildKnowledgeFilter({ table: "acme.sales.orders", record_type: "PAGE" }),
    ).toBe('table = "acme.sales.orders" AND record_type = "PAGE"');
  });

  it("skips undefined and empty values", () => {
    expect(
      buildKnowledgeFilter({
        table: "",
        kind: undefined,
        record_type: "SNIPPET",
      }),
    ).toBe('record_type = "SNIPPET"');
    expect(buildKnowledgeFilter({})).toBe("");
  });

  it("escapes backslashes before quotes", () => {
    // Input is a, \, ", b. Backslash doubles first, then the quote gains one.
    expect(buildKnowledgeFilter({ kind: 'a\\"b' })).toBe('kind = "a\\\\\\"b"');
  });
});

describe("escapeFilterValue", () => {
  it("doubles backslashes", () => {
    expect(escapeFilterValue("C:\\x")).toBe("C:\\\\x");
  });

  it("escapes double quotes", () => {
    expect(escapeFilterValue('say "hi"')).toBe('say \\"hi\\"');
  });
});
