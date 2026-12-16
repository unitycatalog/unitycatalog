// Plain-text rendering of an excerpt. Content may carry Markdown;
// the excerpt line shows its text only: links and images become their text,
// inline-code backticks, emphasis markers, and leading heading markers go, and
// whitespace collapses. Body text keeps its Markdown elsewhere (detail pages
// and preformatted snippet bodies render it separately).

// Code spans are protected from the emphasis pass: a `*` or `_` inside
// backticks is a literal character, not a marker. `_emphasis_` is only
// stripped around words (CommonMark leaves intra-word underscores alone), so
// names like `order_ts` survive, and an emphasis `*` must hug non-space on
// both sides, so `a * b * c` keeps its operators.
export function plainExcerpt(text: string): string {
  const code: string[] = [];
  return text
    .replace(/`([^`]*)`/g, (_, span) => `\u0000${code.push(span) - 1}\u0000`)
    .replace(/!\[([^\]]*)\]\([^)]*\)/g, "$1") // image ![alt](url) -> alt
    .replace(/\[([^\]]*)\]\([^)]*\)/g, "$1") // link [text](url) -> text
    .replace(/\*\*(?=\S)([^*]*?\S)\*\*/g, "$1") // bold
    .replace(/\*(?=\S)([^*\n]*?\S)\*/g, "$1") // italic
    .replace(/(^|\s)__(?=\S)([^_]*?\S)__(?=\s|$|[.,;:!?)])/g, "$1$2")
    .replace(/(^|\s)_(?=\S)([^_]*?\S)_(?=\s|$|[.,;:!?)])/g, "$1$2")
    .replace(/^#{1,6}\s+/, "") // heading marker
    .replace(/\s+/g, " ")
    .trim()
    .replace(/\u0000(\d+)\u0000/g, (_, n) =>
      code[Number(n)].replace(/\s+/g, " ").trim(),
    );
}
