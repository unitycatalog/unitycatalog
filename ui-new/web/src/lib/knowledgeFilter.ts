// The fields a knowledge search filter may name. Each appears at most once.
export type KnowledgeFilter = Partial<
  Record<"record_type" | "kind" | "table" | "function", string>
>;

// escapeFilterValue escapes a value for a double-quoted filter literal.
// Backslashes double first, so the quote escape is not doubled again.
export function escapeFilterValue(value: string): string {
  return value.replace(/\\/g, "\\\\").replace(/"/g, '\\"');
}

// buildKnowledgeFilter joins the non-empty clauses with " AND ", in the order
// given. The bridge passes the string through unchanged.
export function buildKnowledgeFilter(clauses: KnowledgeFilter): string {
  const parts: string[] = [];
  for (const [field, value] of Object.entries(clauses)) {
    if (value) parts.push(`${field} = "${escapeFilterValue(value)}"`);
  }
  return parts.join(" AND ");
}
