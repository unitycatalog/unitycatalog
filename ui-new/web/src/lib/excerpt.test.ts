import { describe, expect, it } from "vitest";
import { plainExcerpt } from "@/lib/excerpt";

describe("plainExcerpt", () => {
  it.each([
    {
      name: "strips markdown links",
      text: "as in [Net revenue](/metrics/net-revenue).",
      want: "as in Net revenue.",
    },
    {
      name: "strips image syntax, keeping the alt text",
      text: "see ![trend chart](/img/trend.png) for detail",
      want: "see trend chart for detail",
    },
    {
      name: "drops inline-code backticks",
      text: "the sum of `orders.amount` over `COMPLETED` orders",
      want: "the sum of orders.amount over COMPLETED orders",
    },
    {
      name: "keeps operators inside code spans",
      text: "totals come from `SUM(price * qty)` and `COUNT(*)`",
      want: "totals come from SUM(price * qty) and COUNT(*)",
    },
    {
      name: "keeps spaced asterisks that are no emphasis pair",
      text: "a * b * c",
      want: "a * b * c",
    },
    {
      name: "drops asterisk emphasis",
      text: "**Gross** bookings, not *net* revenue",
      want: "Gross bookings, not net revenue",
    },
    {
      name: "drops underscore emphasis around words",
      text: "_note_ the threshold",
      want: "note the threshold",
    },
    {
      name: "keeps intra-word underscores",
      text: "filter on order_ts >= start AND order_ts < end",
      want: "filter on order_ts >= start AND order_ts < end",
    },
    {
      name: "drops a leading heading marker",
      text: "## Net revenue",
      want: "Net revenue",
    },
    {
      name: "collapses whitespace",
      text: "line one\n\nline two\twith tabs",
      want: "line one line two with tabs",
    },
  ])("$name", ({ text, want }) => {
    expect(plainExcerpt(text)).toBe(want);
  });
});
