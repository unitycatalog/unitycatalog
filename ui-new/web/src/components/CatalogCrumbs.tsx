import { Link } from "@tanstack/react-router";
import {
  Breadcrumb,
  BreadcrumbItem,
  BreadcrumbLink,
  BreadcrumbList,
  BreadcrumbPage,
  BreadcrumbSeparator,
} from "@/components/ui/breadcrumb";

// Shared catalog > schema > leaf breadcrumb trail used by every detail page.
// `leaf` is the current object's name (rendered as the non-link current page).
// Callers pass only the levels above it; `root` labels the first crumb for
// sections outside the catalog tree (Domains, Pages, ...), and `parent` an
// optional level between root and leaf (e.g. the domain on its graph view).
export default function CatalogCrumbs({
  catalog,
  schema,
  leaf,
  root,
  parent,
}: {
  catalog?: string;
  schema?: string;
  leaf?: string;
  root?: { label: string; to: "/domains" | "/pages" };
  parent?: {
    label: string;
    to: "/domains/$domain";
    params: { domain: string };
  };
}) {
  return (
    <Breadcrumb>
      <BreadcrumbList>
        <BreadcrumbItem>
          <BreadcrumbLink asChild>
            {root ? (
              <Link to={root.to} activeOptions={{ exact: true }}>
                {root.label}
              </Link>
            ) : (
              <Link to="/" activeOptions={{ exact: true }}>
                Catalog
              </Link>
            )}
          </BreadcrumbLink>
        </BreadcrumbItem>
        {catalog && (
          <>
            <BreadcrumbSeparator />
            <BreadcrumbItem>
              {schema || leaf ? (
                <BreadcrumbLink asChild>
                  <Link
                    to="/catalog/$catalog"
                    params={{ catalog }}
                    activeOptions={{ exact: true }}
                  >
                    {catalog}
                  </Link>
                </BreadcrumbLink>
              ) : (
                <BreadcrumbPage>{catalog}</BreadcrumbPage>
              )}
            </BreadcrumbItem>
          </>
        )}
        {catalog && schema && (
          <>
            <BreadcrumbSeparator />
            <BreadcrumbItem>
              {leaf ? (
                <BreadcrumbLink asChild>
                  <Link
                    to="/catalog/$catalog/$schema"
                    params={{ catalog, schema }}
                    activeOptions={{ exact: true }}
                  >
                    {schema}
                  </Link>
                </BreadcrumbLink>
              ) : (
                <BreadcrumbPage>{schema}</BreadcrumbPage>
              )}
            </BreadcrumbItem>
          </>
        )}
        {parent && (
          <>
            <BreadcrumbSeparator />
            <BreadcrumbItem>
              {leaf ? (
                <BreadcrumbLink asChild>
                  <Link
                    to={parent.to}
                    params={parent.params}
                    activeOptions={{ exact: true }}
                  >
                    {parent.label}
                  </Link>
                </BreadcrumbLink>
              ) : (
                <BreadcrumbPage>{parent.label}</BreadcrumbPage>
              )}
            </BreadcrumbItem>
          </>
        )}
        {leaf && (
          <>
            <BreadcrumbSeparator />
            <BreadcrumbItem>
              <BreadcrumbPage className="max-w-md truncate" title={leaf}>
                {leaf}
              </BreadcrumbPage>
            </BreadcrumbItem>
          </>
        )}
      </BreadcrumbList>
    </Breadcrumb>
  );
}
