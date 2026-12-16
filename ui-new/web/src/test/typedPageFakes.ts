import { Code, ConnectError } from "@connectrpc/connect";
import type { CreatePageRequest } from "@/gen/uc/v1/page_pb";
import { PageState } from "@/gen/uc/v1/page_pb";
import type { RpcHandlers } from "@/test/providers";

// An in-memory typed-page catalog behind the PageService handlers.
export type FakePage = {
  id: string;
  displayName: string;
  domain?: string;
  state?: PageState;
  pageType?: string;
  description?: string;
  body?: string;
  ownerIds?: string[];
  synonyms?: string[];
  datatype?: string;
  appliesTo?: string;
  dataMapping?: { assetType: string; assetId: string };
  column?: string;
  origin?: string;
  destination?: string;
  cardinality?: string;
  axioms?: string;
};

export type FakeLink = {
  pageId: string;
  category: string;
  assetType: string;
  assetId: string;
};

export type FakeListCall = {
  domain?: string;
  state?: PageState;
  pageType?: string;
  appliesTo?: string;
  origin?: string;
  destination?: string;
  pageToken: string;
};

type StoredLink = FakeLink & { linkId: string };
type FakeOptions = {
  pages: FakePage[];
  links?: FakeLink[];
  forbidden?: string[];
  unavailable?: string[];
  unreadableAssets?: string[];
  // Per-type asset aliases map UUIDs to current full names.
  assetAliases?: Record<string, Record<string, string>>;
  tableColumns?: Record<string, string[]>;
  failList?: (call: FakeListCall) => boolean;
};

export type TypedPageFake = {
  pages: NonNullable<RpcHandlers["pages"]>;
  listCalls: FakeListCall[];
  creates: CreatePageRequest[];
  linkCreates: {
    pageId: string;
    category: string;
    assetType: string;
    assetId: string;
  }[];
  linkDeletes: { pageId: string; category: string; linkId: string }[];
};

const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const pageId = (value: string) => value.replace(/^pages\//, "");
const normalizedId = (value: string) => {
  const id = pageId(value);
  return uuid.test(id) ? id.toLowerCase() : id;
};
const domainOf = (page: FakePage) => page.domain ?? "domains/finance";
const typeOf = (page: FakePage) => page.pageType;
function invalid(message: string): never {
  throw new ConnectError(message, Code.InvalidArgument);
}

export function typedPageRpc({
  pages: initialPages,
  links: initialLinks = [],
  forbidden = [],
  unavailable = [],
  unreadableAssets = [],
  assetAliases = {},
  tableColumns = {},
  failList = () => false,
}: FakeOptions): TypedPageFake {
  const pages = initialPages.map((page) => ({ ...page }));
  const assetName = (type: string, id: string) =>
    type === "ASSET_TYPE_ACCOUNT_PAGE"
      ? normalizedId(id)
      : (assetAliases[type]?.[id] ?? id);
  const links: StoredLink[] = initialLinks.map((link, index) => ({
    ...link,
    assetId: assetName(link.assetType, link.assetId),
    linkId: String(index),
  }));
  const listCalls: FakeListCall[] = [];
  const creates: CreatePageRequest[] = [];
  const linkCreates: TypedPageFake["linkCreates"] = [];
  const linkDeletes: TypedPageFake["linkDeletes"] = [];
  const createdByRequest = new Map<string, FakePage>();
  // Each fake instance represents one principal; tokens never cross instances.
  const tokens = new Map<string, { scope: string; offset: number }>();
  const pageOf = (id: string) =>
    pages.find((page) => normalizedId(page.id) === normalizedId(id));
  const isForbidden = (id: string) =>
    forbidden.some((value) => normalizedId(value) === normalizedId(id));
  const readable = (id: string) => !!pageOf(id) && !isForbidden(id);
  const reference = (value?: string) =>
    value && readable(value) ? `pages/${normalizedId(value)}` : undefined;
  const summaryOf = (page: FakePage) => {
    const mapping = page.dataMapping;
    const visible =
      mapping &&
      !unreadableAssets.some(
        (id) =>
          assetName(mapping.assetType, id) ===
          assetName(mapping.assetType, mapping.assetId),
      );
    return {
      name: `pages/${page.id}`,
      domain: domainOf(page),
      displayName: page.displayName,
      state: page.state ?? PageState.PUBLISHED,
      updateTime: "",
      description: page.description ?? "",
      pageType: typeOf(page),
      datatype: page.datatype,
      appliesTo: reference(page.appliesTo),
      dataMapping: visible
        ? { ...mapping, assetId: assetName(mapping.assetType, mapping.assetId) }
        : undefined,
      column: visible ? page.column : undefined,
      origin: reference(page.origin),
      destination: reference(page.destination),
      cardinality: page.cardinality,
      axioms: page.axioms,
    };
  };
  const cut = <T>(items: T[], token: string, size: number, scope: string) => {
    const position = token ? tokens.get(token) : undefined;
    if (token && (!position || position.scope !== scope))
      invalid("Invalid page token");
    const offset = position?.offset ?? 0;
    const end = offset + size;
    let nextPageToken = "";
    if (end < items.length) {
      nextPageToken = crypto.randomUUID();
      tokens.set(nextPageToken, { scope, offset: end });
    }
    return { items: items.slice(offset, end), nextPageToken };
  };
  const validate = (page: FakePage) => {
    const type = typeOf(page);
    for (const key of [
      "datatype",
      "appliesTo",
      "dataMapping",
      "column",
      "origin",
      "destination",
      "cardinality",
      "axioms",
    ] as const) {
      const required = [
        "datatype",
        "appliesTo",
        "dataMapping",
        "column",
      ].includes(key)
        ? "PROPERTY"
        : "RELATIONSHIP";
      if (page[key] !== undefined && type !== required)
        invalid(
          `${key.replace(/[A-Z]/g, (c) => `_${c.toLowerCase()}`)} is only allowed for ${required} pages`,
        );
    }
    if (type === "CLASS" && !page.description?.trim())
      invalid("description is required for a CLASS page");
    if (type === "PROPERTY") {
      if (!page.datatype) invalid("datatype is required");
      if (!page.appliesTo) invalid("applies_to is required");
    }
    if (type === "RELATIONSHIP") {
      if (!page.origin) invalid("origin is required");
      if (!page.destination) invalid("destination is required");
    }
    if (page.axioms && new TextEncoder().encode(page.axioms).length > 65536)
      invalid("axioms must be at most 64 KiB in UTF-8");
    if (page.column !== undefined) {
      if (page.column.length > 255)
        invalid("column must be at most 255 characters");
      if (!page.dataMapping) invalid("column requires data_mapping");
      if (page.dataMapping.assetType !== "ASSET_TYPE_UC_TABLE")
        invalid("column requires a table data_mapping");
      const columns =
        tableColumns[
          assetName(page.dataMapping.assetType, page.dataMapping.assetId)
        ];
      if (columns) {
        const matches = columns.filter(
          (name) => name.toLowerCase() === page.column!.toLowerCase(),
        );
        const exact =
          matches.find((name) => name === page.column) ??
          (matches.length === 1 ? matches[0] : undefined);
        if (!exact) invalid("column must name an unambiguous table column");
        page.column = exact;
      }
    }
  };
  const service: NonNullable<RpcHandlers["pages"]> = {
    listPages: (request) => {
      const call: FakeListCall = {
        domain: request.domain,
        state: request.state,
        pageType: request.pageType,
        appliesTo: request.appliesTo,
        origin: request.origin,
        destination: request.destination,
        pageToken: request.page?.pageToken ?? "",
      };
      listCalls.push(call);
      if (failList(call))
        throw new ConnectError("Pages unavailable", Code.Unavailable);
      const size = request.page?.maxResults ?? 50;
      if (size < 1 || size > 100) invalid("Invalid page size");
      if (
        call.pageType &&
        !["DEFAULT", "CLASS", "PROPERTY", "RELATIONSHIP"].includes(
          call.pageType,
        )
      )
        invalid("Invalid page_type");
      const refs = [call.appliesTo, call.origin, call.destination];
      const validRefs = refs.every(
        (value) =>
          value === undefined ||
          (value.startsWith("pages/") &&
            uuid.test(pageId(value)) &&
            readable(value)),
      );
      const matched = validRefs
        ? pages.filter(
            (page) =>
              readable(page.id) &&
              (call.domain === undefined || domainOf(page) === call.domain) &&
              (call.state === undefined ||
                (page.state ?? PageState.PUBLISHED) === call.state) &&
              (call.pageType === undefined || typeOf(page) === call.pageType) &&
              (call.appliesTo === undefined ||
                (page.appliesTo !== undefined &&
                  normalizedId(page.appliesTo) ===
                    normalizedId(call.appliesTo))) &&
              (call.origin === undefined ||
                (page.origin !== undefined &&
                  normalizedId(page.origin) === normalizedId(call.origin))) &&
              (call.destination === undefined ||
                (page.destination !== undefined &&
                  normalizedId(page.destination) ===
                    normalizedId(call.destination))),
          )
        : [];
      const { pageToken, ...filter } = call;
      const result = cut(
        matched,
        pageToken,
        size,
        `pages:${JSON.stringify(filter)}`,
      );
      return {
        pages: result.items.map(summaryOf),
        page: { nextPageToken: result.nextPageToken },
      };
    },
    getPage: (request) => {
      if (isForbidden(request.pageId))
        throw new ConnectError("Page not found", Code.NotFound);
      if (unavailable.includes(request.pageId))
        throw new ConnectError("Try again later", Code.Unavailable);
      const page = pageOf(request.pageId);
      if (!page) throw new ConnectError("Page not found", Code.NotFound);
      return {
        page: {
          ...summaryOf(page),
          body: page.body ?? "",
          ownerIds: page.ownerIds ?? [],
          synonyms: page.synonyms ?? [],
        },
      };
    },
    createPage: (request) => {
      creates.push(request);
      const repeated = request.requestId
        ? createdByRequest.get(request.requestId)
        : undefined;
      if (repeated)
        return { page: { ...summaryOf(repeated), body: repeated.body ?? "" } };
      const created: FakePage = {
        id: crypto.randomUUID(),
        displayName: request.displayName,
        domain: request.domain,
        state: request.state ?? PageState.DRAFT,
        pageType: request.pageType || "DEFAULT",
        description: request.description,
        body: request.body,
        synonyms: [...request.synonyms],
        datatype: request.datatype,
        appliesTo: request.appliesTo,
        dataMapping: request.dataMapping,
        column: request.column,
        origin: request.origin,
        destination: request.destination,
        cardinality: request.cardinality,
        axioms: request.axioms,
      };
      validate(created);
      pages.push(created);
      if (request.requestId) createdByRequest.set(request.requestId, created);
      return { page: { ...summaryOf(created), body: created.body ?? "" } };
    },
    updatePage: (request) => {
      const current = pageOf(request.pageId);
      if (!current || isForbidden(request.pageId))
        throw new ConnectError("Page not found", Code.NotFound);
      const next = { ...current };
      for (const key of [
        "displayName",
        "description",
        "body",
        "state",
        "datatype",
        "appliesTo",
        "dataMapping",
        "column",
        "origin",
        "destination",
        "cardinality",
        "axioms",
      ] as const) {
        if (request[key] !== undefined)
          Object.assign(next, { [key]: request[key] });
      }
      if (request.synonyms) next.synonyms = [...request.synonyms.values];
      const clearKeys = {
        data_mapping: "dataMapping",
        column: "column",
        cardinality: "cardinality",
        axioms: "axioms",
      } as const;
      for (const field of request.clearFields) {
        const key = clearKeys[field as keyof typeof clearKeys];
        if (!key) invalid(`${field} cannot be cleared`);
        if (request[key] !== undefined)
          invalid(`${field} is both set and cleared`);
        const requiredType =
          key === "dataMapping" || key === "column"
            ? "PROPERTY"
            : "RELATIONSHIP";
        if (typeOf(current) !== requiredType)
          invalid(`${field} is only allowed for ${requiredType} pages`);
        delete next[key];
      }
      validate(next);
      Object.assign(current, next);
      for (const key of Object.values(clearKeys))
        if (next[key] === undefined) delete current[key];
      return {
        page: {
          ...summaryOf(current),
          body: current.body ?? "",
          synonyms: current.synonyms ?? [],
        },
      };
    },
    listPageAssetLinks: (request) => {
      const result = cut(
        links.filter(
          (link) =>
            link.pageId === request.pageId &&
            link.category === request.category,
        ),
        request.page?.pageToken ?? "",
        request.page?.maxResults || 50,
        `links:${request.pageId}:${request.category}`,
      );
      return {
        assetLinks: result.items.map((link) => ({
          name: `pageAssetLinks/${link.linkId}`,
          assetType: link.assetType,
          assetId: link.assetId,
          assetScopeId: "",
        })),
        page: { nextPageToken: result.nextPageToken },
      };
    },
    createPageAssetLink: (request) => {
      linkCreates.push({
        pageId: request.pageId,
        category: request.category,
        assetType: request.assetType,
        assetId: request.assetId,
      });
      if (request.category === "DATA_MAPPING") {
        if (
          typeOf(pageOf(request.pageId) ?? { id: "", displayName: "" }) !==
          "CLASS"
        )
          invalid("category DATA_MAPPING requires a CLASS page");
        if (!["ASSET_TYPE_UC_TABLE"].includes(request.assetType))
          invalid("asset_type is invalid for category DATA_MAPPING");
      }
      const assetId = assetName(request.assetType, request.assetId);
      if (request.assetType === "ASSET_TYPE_ACCOUNT_PAGE") {
        if (!uuid.test(assetId)) invalid("asset_id must be a page ID");
        if (normalizedId(request.pageId) === assetId)
          invalid("asset_id cannot name the page itself");
        if (!pageOf(assetId))
          throw new ConnectError("Page not found", Code.NotFound);
      }
      const existing = links.find(
        (link) =>
          link.pageId === request.pageId &&
          link.category === request.category &&
          link.assetType === request.assetType &&
          link.assetId === assetId,
      );
      const link = existing ?? {
        pageId: request.pageId,
        category: request.category,
        assetType: request.assetType,
        assetId,
        linkId: String(links.length),
      };
      if (!existing) links.push(link);
      return {
        assetLink: {
          name: `pageAssetLinks/${link.linkId}`,
          assetType: link.assetType,
          assetId: link.assetId,
          assetScopeId: "",
          createTime: "",
        },
      };
    },
    deletePageAssetLink: (request) => {
      linkDeletes.push({
        pageId: request.pageId,
        category: request.category,
        linkId: request.linkId,
      });
      const index = links.findIndex(
        (link) =>
          link.pageId === request.pageId &&
          link.category === request.category &&
          link.linkId === request.linkId,
      );
      if (index === -1) throw new ConnectError("Link not found", Code.NotFound);
      links.splice(index, 1);
      return {};
    },
  };
  return { pages: service, listCalls, creates, linkCreates, linkDeletes };
}
