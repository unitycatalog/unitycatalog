import { Fragment } from "react";
import { Link } from "@tanstack/react-router";
import type { AssetLink } from "@/gen/uc/v1/snippet_pb";
import { isFullName, splitFullName } from "@/lib/uc";
import { pageIdOf } from "@/lib/typedPages";

// Known asset types are mapped explicitly; any other type is shown as plain text.
export function assetTypeKey(assetType: string): string {
  switch (assetType) {
    case "ASSET_TYPE_UC_TABLE":
      return "table";
    case "ASSET_TYPE_ACCOUNT_PAGE":
      return "page";
    case "ASSET_TYPE_EXTERNAL_URL":
      return "external_url";
    default:
      return assetType.toLowerCase();
  }
}

const categoryLabels: Record<string, string> = {
  SOURCE: "Source",
  RELATED_ASSETS: "Related",
};

// AssetLinkList lists linked tables, pages and URLs. While `pending`,
// each link keeps its element with a neutral, inert target and reads "Loading…".
export default function AssetLinkList({
  links,
  showCategoryLabel = true,
  pending = false,
}: {
  links: AssetLink[];
  showCategoryLabel?: boolean;
  pending?: boolean;
}) {
  if (links.length === 0) {
    return <p className="text-sm text-muted-foreground">No linked assets.</p>;
  }
  return (
    <ul className="min-w-0 max-w-full space-y-3 text-sm">
      {links.map((link) => (
        <li
          key={`${link.category}:${link.assetType}:${link.assetId}`}
          className="flex min-w-0 max-w-full flex-col"
        >
          {showCategoryLabel && (
            <span className="text-xs text-muted-foreground">
              {categoryLabels[link.category] ?? link.category}
            </span>
          )}
          <AssetTarget link={link} pending={pending} />
        </li>
      ))}
    </ul>
  );
}

function AssetTarget({ link, pending }: { link: AssetLink; pending: boolean }) {
  if (pending) {
    return (
      <Link to="/domains" disabled className="font-medium">
        Loading…
      </Link>
    );
  }
  const label = link.assetId;
  switch (assetTypeKey(link.assetType)) {
    case "table": {
      if (!isFullName(link.assetId)) {
        return (
          <span className="min-w-0 max-w-full [overflow-wrap:anywhere]">
            <AssetName name={label} />
          </span>
        );
      }
      const [catalog, schema, table] = splitFullName(link.assetId);
      return (
        <Link
          to="/catalog/$catalog/$schema/table/$table"
          params={{ catalog, schema, table }}
          aria-label={label}
          className="min-w-0 max-w-full [overflow-wrap:anywhere] font-medium hover:underline"
        >
          <AssetName name={label} />
        </Link>
      );
    }
    case "page":
      return (
        <Link
          to="/pages/$page"
          params={{ page: pageIdOf(link.assetId) }}
          aria-label={label}
          className="min-w-0 max-w-full [overflow-wrap:anywhere] font-medium hover:underline"
        >
          <AssetName name={label} />
        </Link>
      );
    case "external_url":
      return <ExternalLink url={link.assetId} />;
    default:
      return (
        <span className="min-w-0 max-w-full [overflow-wrap:anywhere]">
          <AssetName name={label} />
        </span>
      );
  }
}

function AssetName({ name }: { name: string }) {
  return name.split(/([._])/).map((part, index) => (
    <Fragment key={index}>
      {part}
      {(part === "." || part === "_") && <wbr />}
    </Fragment>
  ));
}

// ExternalLink opens only http(s) URLs, in a new tab. Other schemes render as
// text so a stored value cannot run script through a link.
function ExternalLink({ url }: { url: string }) {
  if (!isHttpUrl(url)) return <span className="break-all">{url}</span>;
  return (
    <a
      href={url}
      target="_blank"
      rel="noopener noreferrer"
      className="break-all font-medium hover:underline"
    >
      {url}
    </a>
  );
}

// isHttpUrl reports whether the value is an absolute http or https URL.
export function isHttpUrl(value: string): boolean {
  try {
    const { protocol } = new URL(value);
    return protocol === "http:" || protocol === "https:";
  } catch {
    return false;
  }
}
