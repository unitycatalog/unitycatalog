import type { ReactNode } from "react";
import type { LucideIcon } from "lucide-react";
import CatalogCrumbs from "@/components/CatalogCrumbs";
import { Badge } from "@/components/ui/badge";

// EntityHeader is the shared page header for every detail view: the catalog >
// schema breadcrumb trail, then a title row with an icon, the object name, and
// zero or more type badges (e.g. MANAGED / DELTA on a table). Pass only the
// levels above the named object (catalog for a schema page, neither for a
// catalog page), so the trail never repeats the current entity; `root` labels
// the first crumb for sections outside the catalog tree (Domains, Pages, ...).
export default function EntityHeader({
  catalog,
  schema,
  name,
  Icon,
  badges,
  tagKey,
  actions,
  root,
  parent,
}: {
  catalog?: string;
  schema?: string;
  name: string;
  Icon: LucideIcon;
  badges?: string[];
  tagKey?: string;
  actions?: ReactNode;
  root?: { label: string; to: "/domains" | "/pages" };
  parent?: {
    label: string;
    to: "/domains/$domain";
    params: { domain: string };
  };
}) {
  return (
    <div className="space-y-3 border-b px-6 py-4">
      <CatalogCrumbs
        catalog={catalog}
        schema={schema}
        leaf={name}
        root={root}
        parent={parent}
      />
      <div className="flex items-center justify-between gap-3">
        <div className="flex min-w-0 items-center gap-2.5">
          <Icon className="h-6 w-6 shrink-0 text-chart-1" />
          {/* tabIndex=-1 lets flows that replace the focused control (Edit,
              Save) hand focus back to the page heading without tabbing to it. */}
          <h1
            tabIndex={-1}
            className="truncate text-lg font-semibold"
            title={name}
          >
            {name}
          </h1>
          {(badges ?? []).map((b) => (
            <Badge key={b} variant="secondary" className="uppercase">
              {b}
            </Badge>
          ))}
          {tagKey && (
            <Badge variant="secondary" className="normal-case">
              Tag key: {tagKey}
            </Badge>
          )}
        </div>
        {actions && (
          <div className="flex shrink-0 items-center gap-2">{actions}</div>
        )}
      </div>
    </div>
  );
}
