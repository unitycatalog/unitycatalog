import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { describe, expect, it } from "vitest";
import { create, type MessageInitShape } from "@bufbuild/protobuf";
import {
  DomainAssetSchema,
  DomainSchema,
  type DomainAsset,
  type Domain,
  type Domain,
} from "@/gen/uc/v1/domain_pb";
import { PageSummarySchema, type PageSummary } from "@/gen/uc/v1/page_pb";
import {
  buildDomainGraph as buildPageGraph,
  clientToView,
  ctmScale,
  cullGraphLabels,
  cullRelationshipLabels,
  addRelationshipCallouts,
  repairSelectedNodeLabels,
  NODE_LABEL_REPAIR_CANDIDATE_BUDGET,
  RELATIONSHIP_CALLOUT_MAX_PX,
  RELATIONSHIP_CALLOUT_CANDIDATE_BUDGET,
  RELATIONSHIP_CALLOUT_FRAME_BUDGET,
  type CalloutSearchAudit,
  reservePriorityGraphLabels,
  relationshipPaths,
  directedEdgeId,
  isDirectedEdge,
  fitLabel,
  fitGraphView,
  fitView,
  layoutDomainGraph,
  CONTROLS_RESERVE,
  LEGEND_RESERVE,
  nodeRadius,
  nodeLabelLeader,
  recenterGraphView,
  resizeGraphView,
  graphContentKey,
  type DomainGraph,
  type GraphNodeType,
  type LabelBox,
  type PageLinkRef,
} from "@/lib/domainGraph";

// Synthetic pages keep the dense-graph coverage independent of removed record types.
type FixturePage = {
  name: string;
  displayName?: string;
  assetLinks?: Array<{ assetType: string; assetId: string }>;
};
function buildDomainGraph(
  domain: Domain,
  assets: DomainAsset[],
  fixtures: FixturePage[],
  pages: PageSummary[],
  links: PageLinkRef[],
): DomainGraph {
  const extraPages = fixtures.map((item) =>
    create(PageSummarySchema, {
      name: item.name,
      displayName: item.displayName,
    }),
  );
  const extraLinks = fixtures.flatMap((item) =>
    (item.assetLinks ?? []).map((asset) => ({
      pageId: item.name.split("/").pop()!,
      category: "RELATED_ASSETS",
      assetType: asset.assetType,
      assetId: asset.assetId,
    })),
  );
  return buildPageGraph(
    domain,
    assets,
    [...extraPages, ...pages],
    [...links, ...extraLinks],
  );
}

const domain = create(DomainSchema, {
  name: "domains/finance",
  domainId: "finance",
  tagKey: "area",
});

const table = (fullName: string): DomainAsset =>
  create(DomainAssetSchema, { securableType: "table", fullName });

const fixturePage = (item: FixturePage): FixturePage => item;

const page = (name: string, displayName: string): PageSummary =>
  create(PageSummarySchema, { name, displayName });

const link = (assetType: string, assetId: string) => ({ assetType, assetId });

// The fixture domain has 3 tables and 2 pages.
// p1 links a table; p2 links p1 and an external URL.
const financeAssets = [
  table("acme.sales.customers"),
  table("acme.sales.orders"),
  table("acme.sales.refunds"),
];

const financePages = [
  page("pages/p1", "Revenue policy"),
  page("pages/p2", "Travel policy"),
];

const financePageLinks: PageLinkRef[] = [
  {
    pageId: "p1",
    category: "RELATED_ASSETS",
    assetType: "ASSET_TYPE_UC_TABLE",
    assetId: "acme.sales.orders",
  },
  {
    pageId: "p2",
    category: "SOURCE",
    assetType: "ASSET_TYPE_ACCOUNT_PAGE",
    assetId: "p1",
  },
  {
    pageId: "p2",
    category: "SOURCE",
    assetType: "ASSET_TYPE_EXTERNAL_URL",
    assetId: "https://example.com/policy",
  },
];

const financeGraph = () =>
  buildDomainGraph(domain, financeAssets, [], financePages, financePageLinks);

const countByType = (nodes: DomainGraph["nodes"], type: GraphNodeType) =>
  nodes.filter((node) => node.type === type).length;

const countByEdgeType = (graph: DomainGraph, type: string) =>
  graph.edges.filter((edge) => edge.type === type).length;

describe("buildDomainGraph", () => {
  it("connects a bare page-link UUID to its page node", () => {
    const source = "11111111-1111-4111-8111-111111111111";
    const target = "22222222-2222-4222-8222-222222222222";
    const graph = buildDomainGraph(
      domain,
      [],
      [],
      [page(`pages/${source}`, "Source"), page(`pages/${target}`, "Target")],
      [
        {
          pageId: source,
          category: "RELATED_ASSETS",
          assetType: "ASSET_TYPE_ACCOUNT_PAGE",
          assetId: target,
        },
      ],
    );
    expect(graph.edges).toContainEqual({
      type: "page-link",
      from: `page:${source}`,
      to: `page:${target}`,
    });
  });
  it("counts the fixture's nodes and edges by type", () => {
    // Nodes: 1 domain + 3 tables + 2 pages.
    const graph = financeGraph();
    expect(graph.nodes).toHaveLength(6);
    expect(countByType(graph.nodes, "domain")).toBe(1);
    expect(countByType(graph.nodes, "table")).toBe(3);
    expect(countByType(graph.nodes, "page")).toBe(2);
    // Three membership edges, one table link and one page link.
    expect(graph.edges).toHaveLength(5);
    expect(countByEdgeType(graph, "membership")).toBe(3);
    expect(countByEdgeType(graph, "asset-link")).toBe(1);
    expect(countByEdgeType(graph, "page-link")).toBe(1);
  });

  it("marks links to assets outside the graph as other links", () => {
    const graph = financeGraph();
    const byId = new Map(graph.nodes.map((node) => [node.id, node]));
    // p2 links the external URL; its link to p1 is an edge, not an other link.
    expect(byId.get("page:p2")?.otherLinks).toBe(1);
    expect(byId.get("page:p2")?.degree).toBe(1);
    expect(byId.get("table:acme.sales.refunds")?.otherLinks).toBe(0);
  });

  it("counts page links to off-graph targets without inventing nodes", () => {
    const graph = buildDomainGraph(
      domain,
      [],
      [],
      [page("pages/p", "Policy")],
      [
        {
          pageId: "p",
          category: "SOURCE",
          assetType: "ASSET_TYPE_UC_TABLE",
          assetId: "shop.sales.hidden",
        },
        {
          pageId: "p",
          category: "SOURCE",
          assetType: "ASSET_TYPE_ACCOUNT_PAGE",
          assetId: "missing",
        },
      ],
    );
    expect(graph.nodes.find((node) => node.id === "page:p")?.otherLinks).toBe(
      2,
    );
    expect(graph.edges).toEqual([]);
    expect(graph.nodes).toHaveLength(2);
  });

  it("ignores function domain assets", () => {
    const graph = buildDomainGraph(
      domain,
      [
        table("acme.sales.customers"),
        create(DomainAssetSchema, {
          securableType: "FUNCTION",
          fullName: "acme.sales.net_revenue",
        }),
      ],
      [],
      [],
      [],
    );
    expect(countByType(graph.nodes, "table")).toBe(1);
    expect(countByType(graph.nodes, "domain")).toBe(1);
    expect(graph.edges).toHaveLength(1);
    expect(countByEdgeType(graph, "membership")).toBe(1);
  });

  it("deduplicates repeated page asset links", () => {
    const graph = buildDomainGraph(
      domain,
      financeAssets,
      [
        fixturePage({
          name: "pages/duplicate",
          displayName: "Twice",
          assetLinks: [
            link("ASSET_TYPE_UC_TABLE", "acme.sales.customers"),
            link("ASSET_TYPE_UC_TABLE", "acme.sales.customers"),
          ],
        }),
      ],
      [],
      [],
    );
    expect(countByEdgeType(graph, "asset-link")).toBe(1);
    expect(graph.edges).toHaveLength(4);
  });
});

const typedPages = () => [
  create(PageSummarySchema, {
    name: "pages/customer",
    displayName: "Customer",
    pageType: "CLASS",
  }),
  create(PageSummarySchema, {
    name: "pages/order",
    displayName: "Order",
    pageType: "CLASS",
  }),
  create(PageSummarySchema, {
    name: "pages/code",
    displayName: "Code",
    pageType: "PROPERTY",
  }),
  page("pages/notes", "Notes"),
  ...[
    ["buys", "Buys", "customer", "order"],
    ["returns", "Returns", "customer", "order"],
    ["buyer", "Has buyer", "order", "customer"],
    ["refers", "Refers", "customer", "customer"],
  ].map(([id, displayName, origin, destination]) =>
    create(PageSummarySchema, {
      name: `pages/${id}`,
      displayName,
      pageType: "RELATIONSHIP",
      origin: `pages/${origin}`,
      destination: `pages/${destination}`,
      cardinality: "MANY_TO_ONE",
    }),
  ),
];

const typedGraph = (links: PageLinkRef[] = []) =>
  buildDomainGraph(domain, financeAssets, [], typedPages(), links);

describe("typed structure", () => {
  it("counts class links to absent or non-class targets in the unavailable notice", () => {
    const graph = buildDomainGraph(
      domain,
      [],
      [],
      [
        create(PageSummarySchema, { name: "pages/a", pageType: "CLASS" }),
        create(PageSummarySchema, {
          name: "pages/not-class",
          pageType: "DEFAULT",
        }),
      ],
      [
        {
          pageId: "a",
          category: "CHILD_OF",
          assetType: "ASSET_TYPE_ACCOUNT_PAGE",
          assetId: "missing",
        },
        {
          pageId: "a",
          category: "REPLACES",
          assetType: "ASSET_TYPE_ACCOUNT_PAGE",
          assetId: "not-class",
        },
      ],
    );
    expect(graph.edges).toEqual([]);
    expect(graph.unavailableRelationships).toBe(2);
    expect(graph.nodes.some((node) => node.id === "page:missing")).toBe(false);
  });

  it("leaves the complete untyped graph unchanged without typed pages", () => {
    const graph = buildDomainGraph(
      domain,
      [table("shop.sales.orders")],
      [],
      [page("pages/p", "Policy")],
      [
        {
          pageId: "p",
          category: "SOURCE",
          assetType: "ASSET_TYPE_UC_TABLE",
          assetId: "shop.sales.orders",
        },
      ],
    );
    expect(graph).toEqual({
      nodes: [
        {
          id: "domain:finance",
          ref: "finance",
          type: "domain",
          name: "finance",
          fullName: "domains/finance",
          degree: 1,
          otherLinks: 0,
        },
        {
          id: "table:shop.sales.orders",
          ref: "shop.sales.orders",
          type: "table",
          name: "orders",
          fullName: "shop.sales.orders",
          degree: 2,
          otherLinks: 0,
        },
        {
          id: "page:p",
          ref: "p",
          type: "page",
          name: "Policy",
          fullName: "pages/p",
          degree: 1,
          otherLinks: 0,
        },
      ],
      edges: [
        {
          type: "membership",
          from: "domain:finance",
          to: "table:shop.sales.orders",
        },
        { type: "asset-link", from: "page:p", to: "table:shop.sales.orders" },
      ],
    });
  });

  it("keys typed edge identity and direction for history restoration", () => {
    const pages = [
      create(PageSummarySchema, { name: "pages/a", pageType: "CLASS" }),
      create(PageSummarySchema, { name: "pages/b", pageType: "CLASS" }),
      create(PageSummarySchema, {
        name: "pages/p",
        pageType: "PROPERTY",
        appliesTo: "pages/a",
      }),
    ];
    const links: PageLinkRef[] = [
      {
        pageId: "a",
        category: "CHILD_OF",
        assetType: "ASSET_TYPE_ACCOUNT_PAGE",
        assetId: "b",
      },
      {
        pageId: "a",
        category: "DATA_MAPPING",
        assetType: "ASSET_TYPE_UC_TABLE",
        assetId: "shop.sales.orders",
      },
    ];
    const key = () =>
      graphContentKey(
        JSON.stringify(buildDomainGraph(domain, [], [], pages, links)),
      );
    const original = key();
    links[0] = { ...links[0], pageId: "b", assetId: "a" };
    expect(key()).not.toBe(original);
    links[0] = { ...links[0], pageId: "a", assetId: "b", category: "REPLACES" };
    expect(key()).not.toBe(original);
    links[0] = { ...links[0], category: "CHILD_OF" };
    links[1] = { ...links[1], assetId: "shop.sales.items" };
    expect(key()).not.toBe(original);
    links[1] = { ...links[1], assetId: "shop.sales.orders" };
    pages[2].appliesTo = "pages/b";
    expect(key()).not.toBe(original);
  });

  it("retains a relationship with an off-graph non-ontology link", () => {
    const graph = typedGraph([
      {
        pageId: "buys",
        category: "SOURCE",
        assetType: "ASSET_TYPE_EXTERNAL_URL",
        assetId: "https://example.org/reference",
      },
    ]);
    expect(graph.nodes.find((node) => node.id === "page:buys")).toMatchObject({
      otherLinks: 1,
    });
    expect(
      graph.edges.some((edge) => edge.relationship?.name === "pages/buys"),
    ).toBe(true);
  });

  it("ignores data mapping links that are not tables", () => {
    const graph = buildDomainGraph(
      domain,
      [],
      [],
      [create(PageSummarySchema, { name: "pages/class", pageType: "CLASS" })],
      [
        {
          pageId: "class",
          category: "DATA_MAPPING",
          assetType: "ASSET_TYPE_EXTERNAL_URL",
          assetId: "https://example.org/calculate",
        },
      ],
    );
    expect(
      graph.nodes.some(
        (node) => node.fullName === "https://example.org/calculate",
      ),
    ).toBe(false);
    expect(graph.edges.some((edge) => edge.type === "mapping")).toBe(false);
  });

  it("draws directed class links, property ownership and readable mappings", () => {
    const pages = [
      create(PageSummarySchema, { name: "pages/parent", pageType: "CLASS" }),
      create(PageSummarySchema, {
        name: "pages/child",
        pageType: "CLASS",
      }),
      create(PageSummarySchema, {
        name: "pages/code",
        pageType: "PROPERTY",
        appliesTo: "pages/child",
      }),
      create(PageSummarySchema, { name: "pages/hidden", pageType: "PROPERTY" }),
    ];
    const graph = buildDomainGraph(domain, [], [], pages, [
      {
        pageId: "child",
        category: "CHILD_OF",
        assetType: "ASSET_TYPE_ACCOUNT_PAGE",
        assetId: "parent",
      },
      {
        pageId: "child",
        category: "EQUIVALENT_TO",
        assetType: "ASSET_TYPE_ACCOUNT_PAGE",
        assetId: "parent",
      },
      {
        pageId: "parent",
        category: "REPLACES",
        assetType: "ASSET_TYPE_ACCOUNT_PAGE",
        assetId: "child",
      },
      {
        pageId: "child",
        category: "DATA_MAPPING",
        assetType: "ASSET_TYPE_UC_TABLE",
        assetId: "shop.sales.orders",
      },
    ]);
    expect(graph.edges).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          type: "class-link",
          from: "page:child",
          to: "page:parent",
          label: "subclass of",
        }),
        expect.objectContaining({
          type: "class-link",
          from: "page:child",
          to: "page:parent",
          label: "equivalent to",
        }),
        expect.objectContaining({
          type: "class-link",
          from: "page:parent",
          to: "page:child",
          label: "replaces",
        }),
        expect.objectContaining({
          type: "property",
          from: "page:code",
          to: "page:child",
        }),
        expect.objectContaining({
          type: "mapping",
          from: "page:child",
          to: "table:shop.sales.orders",
          label: "maps to",
        }),
      ]),
    );
    expect(graph.nodes).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          id: "table:shop.sales.orders",
          type: "table",
        }),
      ]),
    );
    expect(graph.edges.some((edge) => edge.from === "page:hidden")).toBe(false);
    expect(graph.unavailableRelationships).toBe(1);
  });
});

describe("typed relationships", () => {
  it("keeps parallel, reverse and self relationships separate by resource identity", () => {
    const graph = typedGraph();
    const relationships = graph.edges.filter(
      (edge) => edge.type === "relationship",
    );
    expect(relationships).toMatchObject([
      {
        from: "page:customer",
        to: "page:order",
        relationship: {
          name: "pages/buys",
          label: "Buys",
          cardinality: "MANY_TO_ONE",
        },
      },
      {
        from: "page:customer",
        to: "page:order",
        relationship: { name: "pages/returns" },
      },
      {
        from: "page:order",
        to: "page:customer",
        relationship: { name: "pages/buyer" },
      },
      {
        from: "page:customer",
        to: "page:customer",
        relationship: { name: "pages/refers" },
      },
    ]);
    expect(relationships).toHaveLength(4);
    expect(
      graph.nodes.filter((node) => node.type === "page").map((node) => node.id),
    ).toEqual(["page:customer", "page:order", "page:code", "page:notes"]);
    expect(
      graph.nodes.find((node) => node.id === "page:customer"),
    ).toMatchObject({ pageType: "CLASS", degree: 5 });
    expect(graph.edges.filter((edge) => edge.type !== "relationship")).toEqual(
      buildDomainGraph(domain, financeAssets, [], [], []).edges,
    );
  });

  it("retains the relationship node and both untyped edges when they are incident to it", () => {
    const graph = typedGraph([
      {
        pageId: "buys",
        category: "SOURCE",
        assetType: "ASSET_TYPE_UC_TABLE",
        assetId: "acme.sales.orders",
      },
      {
        pageId: "notes",
        category: "RELATED_ASSETS",
        assetType: "ASSET_TYPE_ACCOUNT_PAGE",
        assetId: "buys",
      },
    ]);
    expect(graph.nodes.some((node) => node.id === "page:buys")).toBe(true);
    expect(graph.edges).toEqual(
      expect.arrayContaining([
        {
          type: "asset-link",
          from: "page:buys",
          to: "table:acme.sales.orders",
        },
        { type: "page-link", from: "page:notes", to: "page:buys" },
        expect.objectContaining({
          type: "relationship",
          from: "page:customer",
          to: "page:order",
          relationship: expect.objectContaining({ name: "pages/buys" }),
        }),
      ]),
    );
    const ids = new Set(graph.nodes.map((node) => node.id));
    for (const edge of graph.edges) {
      expect(ids.has(edge.from)).toBe(true);
      expect(ids.has(edge.to)).toBe(true);
    }
    expect(() => layoutDomainGraph(graph)).not.toThrow();
  });

  it("does not invent endpoints for wrong-type, missing, hidden or off-domain classes", () => {
    const pages = typedPages().slice(0, 4);
    for (const [id, origin, destination] of [
      ["wrong-origin", "pages/code", "pages/order"],
      ["wrong-destination", "pages/customer", "pages/notes"],
      ["missing", "", "pages/order"],
      ["hidden", "pages/hidden", "pages/order"],
      ["off-domain", "pages/customer", "pages/elsewhere"],
    ])
      pages.push(
        create(PageSummarySchema, {
          name: `pages/unresolved-${id}`,
          pageType: "RELATIONSHIP",
          origin,
          destination,
        }),
      );
    const graph = buildDomainGraph(domain, [], [], pages, []);
    expect(graph.edges).toEqual([]);
    expect(graph.nodes).toHaveLength(10);
    expect(
      graph.nodes.some((node) =>
        ["page:hidden", "page:elsewhere"].includes(node.id),
      ),
    ).toBe(false);
    // The fixture also contains one property without a readable class.
    expect(graph.unavailableRelationships).toBe(6);
    expect(graph.unavailableProperties).toBe(1);
  });

  it("deduplicates relationship resources and preserves unknown page types and unnamed relationships", () => {
    const pages = typedPages();
    pages[4].displayName = "";
    pages.push(
      pages[4],
      create(PageSummarySchema, { name: "pages/future", pageType: "FUTURE" }),
    );
    const graph = buildDomainGraph(domain, [], [], pages, []);
    expect(
      graph.edges.filter((edge) => edge.type === "relationship"),
    ).toHaveLength(4);
    expect(
      graph.edges.find((edge) => edge.relationship?.name === "pages/buys")
        ?.relationship?.label,
    ).toBe("buys");
    expect(graph.nodes.find((node) => node.id === "page:future")).toMatchObject(
      { type: "page", pageType: "FUTURE" },
    );
  });

  it("keeps untyped graph content unchanged when there are no typed pages", () => {
    expect(financeGraph().edges).toHaveLength(5);
    expect(financeGraph().nodes).toHaveLength(6);
    expect(JSON.stringify(financeGraph())).not.toContain("relationship");
  });

  it("keys relationship identity, label, direction and cardinality for history restoration", () => {
    const pages = typedPages();
    const key = () =>
      graphContentKey(
        JSON.stringify(buildDomainGraph(domain, [], [], pages, [])),
      );
    const initial = key();
    expect(key()).toBe(initial);
    for (const change of [
      { displayName: "Purchases" },
      { name: "pages/purchases" },
      { origin: "pages/order", destination: "pages/customer" },
      { cardinality: "ONE_TO_ONE" },
    ]) {
      const original = pages[4];
      pages[4] = create(PageSummarySchema, { ...original, ...change });
      expect(key()).not.toBe(initial);
      pages[4] = original;
    }
  });
});

const circlesDoNotOverlap = (graph: DomainGraph) => {
  const layout = layoutDomainGraph(graph);
  for (const node of layout.nodes) {
    expect(node.x).toBeGreaterThanOrEqual(node.r);
    expect(node.x).toBeLessThanOrEqual(layout.width - node.r);
    expect(node.y).toBeGreaterThanOrEqual(node.r);
    expect(node.y).toBeLessThanOrEqual(layout.height - node.r);
  }
  for (let i = 0; i < layout.nodes.length; i++) {
    for (let j = i + 1; j < layout.nodes.length; j++) {
      const a = layout.nodes[i];
      const b = layout.nodes[j];
      const distance = Math.hypot(a.x - b.x, a.y - b.y);
      expect(distance).toBeGreaterThanOrEqual(a.r + b.r - 1e-6);
    }
  }
};

// 15 tables, 54 pages and 167 edges; table t0 has degree 11.
function showcaseGraph(): DomainGraph {
  const tableNames = [
    "customers",
    "orders",
    "refunds",
    "customer_lifetime_value_daily",
    "order_line_items_enriched",
    "shipment_tracking_events_raw",
    "warehouse_inventory_snapshots",
    "supplier_contract_terms_history",
    "fulfillment_exception_reports",
    "payment_settlement_batches",
    "return_authorization_requests",
    "carrier_rate_card_versions",
    "store_location_master_dim",
    "product_margin_monthly_rollup",
    "dispute_case_resolutions",
  ];
  const concepts = [
    "lifetime value",
    "settled amount",
    "active shipment",
    "net refund",
    "dispute win rate",
    "on-hand quantity",
    "contract term length",
    "exception backlog",
    "return authorization",
    "carrier rate",
    "gross margin",
    "store region",
  ];
  const nodes: DomainGraph["nodes"] = [
    {
      id: "d",
      ref: "finance",
      type: "domain",
      name: "finance",
      fullName: "domains/finance",
      degree: 0,
      otherLinks: 0,
    },
    ...tableNames.map((name, i) => ({
      id: `t${i}`,
      ref: `acme.sales.${name}`,
      type: "table" as const,
      name,
      fullName: `acme.sales.${name}`,
      degree: 0,
      otherLinks: 0,
    })),
    ...Array.from({ length: 44 }, (_, i) => ({
      id: `s${i}`,
      ref: `s${i}`,
      type: "page" as const,
      name: `${["Business term", "Meaning of", "Reference", "Filter for"][i % 4]} ${i} ${concepts[i % concepts.length]}`,
      fullName: `pages/s${i}`,

      degree: 0,
      otherLinks: 0,
    })),
    ...Array.from({ length: 10 }, (_, i) => ({
      id: `p${i}`,
      ref: `p${i}`,
      type: "page" as const,
      name: `Finance ${concepts[i]} reference`,
      fullName: `pages/p${i}`,
      degree: 0,
      otherLinks: 0,
    })),
  ];
  const edges: DomainGraph["edges"] = [];
  for (let i = 0; i < 15; i++)
    edges.push({ type: "membership", from: "d", to: `t${i}` });
  for (let i = 0; i < 44; i++) {
    const first = i < 10 ? 0 : 1 + (i % 14);
    let second = 1 + ((i * 3 + 5) % 14);
    if (second === first) second = 1 + (second % 14);
    edges.push(
      { type: "asset-link", from: `s${i}`, to: `t${first}` },
      { type: "asset-link", from: `s${i}`, to: `t${second}` },
    );
  }
  for (let i = 0; i < 10; i++) {
    edges.push(
      { type: "asset-link", from: `p${i}`, to: `t${1 + (i % 14)}` },
      { type: "asset-link", from: `p${i}`, to: `t${1 + ((i + 5) % 14)}` },
      { type: "page-link", from: `p${i}`, to: `p${(i + 1) % 10}` },
      { type: "page-link", from: `p${i}`, to: `p${(i + 3) % 10}` },
    );
  }
  for (let i = 0; i < 24; i++)
    edges.push({
      type: "page-link",
      from: `s${i}`,
      to: `s${(i + 3) % 44}`,
    });
  const byId = new Map(nodes.map((node) => [node.id, node]));
  for (const edge of edges) {
    byId.get(edge.from)!.degree++;
    byId.get(edge.to)!.degree++;
  }
  return { nodes, edges };
}

function typedShowcaseGraph(): DomainGraph {
  const graph = showcaseGraph();
  const ontology = typedGraph();
  graph.nodes.push(...ontology.nodes.filter((node) => node.type === "page"));
  graph.edges.push(
    ...ontology.edges.filter((edge) => edge.type === "relationship"),
  );
  return graph;
}

describe("typed showcase geometry", () => {
  it("stops the global candidate search at its hard limit", () => {
    const layout = layoutDomainGraph(typedGraph());
    const a = {
      ...layout.nodes.find((node) => node.id === "page:customer")!,
      x: 200,
      y: 200,
      r: 15,
    };
    const b = {
      ...layout.nodes.find((node) => node.id === "page:order")!,
      x: 800,
      y: 200,
      r: 15,
    };
    layout.nodes = [a, b];
    const paths = Array.from({ length: 400 }, (_, i) => ({
      edge: {
        type: "relationship" as const,
        from: a.id,
        to: b.id,
        relationship: { name: `pages/r${i}`, label: "Link" },
      },
      d: "M 200 200 Q 500 500 800 200",
      x: 500,
      y: 350,
      bounds: { minX: 200, maxX: 800, minY: 200, maxY: 500 },
    }));
    const work = { candidates: 0 };
    const labels = cullRelationshipLabels(
      paths,
      layout,
      { x: 0, y: 0, scale: 1 },
      [],
      { width: 1000, height: 600 },
      [{ minX: 0, maxX: 1000, minY: 160, maxY: 400 }],
      [],
      work,
    );
    expect(labels).toEqual([]);
    expect(work.candidates).toBe(2000);
  });

  it("bounds candidate work and response time on a crowded typed graph", () => {
    const nodes: DomainGraph["nodes"] = [
      {
        id: "domain:d",
        ref: "d",
        type: "domain",
        name: "d",
        fullName: "domains/d",
        degree: 0,
        otherLinks: 0,
      },
    ];
    const edges: DomainGraph["edges"] = [];
    for (let i = 0; i < 20; i++)
      nodes.push({
        id: `page:c${i}`,
        ref: `c${i}`,
        type: "page",
        name: `Class ${i}`,
        fullName: `pages/c${i}`,
        pageType: "CLASS",
        degree: 0,
        otherLinks: 0,
      });
    for (let i = 0; i < 40; i++) {
      nodes.push({
        id: `table:t${i}`,
        ref: `t${i}`,
        type: "table",
        name: `Table ${i}`,
        fullName: `shop.data.t${i}`,
        degree: 0,
        otherLinks: 0,
      });
      edges.push({ type: "membership", from: "domain:d", to: `table:t${i}` });
    }
    for (let i = 0; i < 20; i++)
      for (const step of [1, 7]) {
        const a = `page:c${i}`,
          b = `page:c${(i + step) % 20}`;
        edges.push({
          type: "relationship",
          from: a,
          to: b,
          relationship: {
            name: `pages/r${i}-${step}`,
            label: `Relationship ${i}`,
          },
        });
        edges.push({
          type: "relationship",
          from: b,
          to: a,
          relationship: { name: `pages/s${i}-${step}`, label: `Reverse ${i}` },
        });
      }
    const byId = new Map(nodes.map((node) => [node.id, node]));
    for (const edge of edges) {
      byId.get(edge.from)!.degree++;
      byId.get(edge.to)!.degree++;
    }
    const layout = layoutDomainGraph({ nodes, edges });
    const paths = relationshipPaths(layout, edges);
    const viewport = { width: 1104, height: 692 };
    const view = fitGraphView(layout, viewport);
    const labels = cullGraphLabels(layout, edges, view, null, viewport, []);
    const elapsed: number[] = [];
    for (let i = 0; i < 3; i++) {
      const work = { candidates: 0 };
      const start = performance.now();
      cullRelationshipLabels(
        paths,
        layout,
        view,
        labels,
        viewport,
        [],
        edges,
        work,
      );
      elapsed.push(performance.now() - start);
      expect(work.candidates).toBeGreaterThan(0);
      expect(work.candidates).toBeLessThanOrEqual(2000);
    }
    elapsed.sort((a, b) => a - b);
    expect(elapsed[1]).toBeLessThan(200);
  });

  it("preserves full-circle label clearance and the candidate budget with typed relationships", () => {
    const graph = typedShowcaseGraph();
    expect(
      graph.edges.filter((edge) => edge.type === "relationship"),
    ).toHaveLength(4);
    circlesDoNotOverlap(graph);
    labelsDoNotCollide(graph);
    const layout = layoutDomainGraph(graph);
    for (const viewport of [
      { width: 1102, height: 692 },
      { width: 626, height: 512 },
    ]) {
      const work = { candidates: 0 };
      const labels = cullGraphLabels(
        layout,
        graph.edges,
        fitGraphView(layout, viewport),
        null,
        viewport,
        [],
        work,
      );
      expect(labels.length).toBeGreaterThan(0);
      expect(work.candidates).toBeLessThan(30000);
    }
  });
});

function distanceToCurve(d: string, x: number, y: number): number {
  const v = d.match(/-?\d+(?:\.\d+)?(?:e[+-]?\d+)?/gi)!.map(Number);
  let nearest = Infinity;
  for (let i = 0; i <= 400; i++) {
    const t = i / 400;
    const u = 1 - t;
    const px = d.includes(" Q ")
      ? u * u * v[0] + 2 * u * t * v[2] + t * t * v[4]
      : u * v[0] + t * v[2];
    const py = d.includes(" Q ")
      ? u * u * v[1] + 2 * u * t * v[3] + t * t * v[5]
      : u * v[1] + t * v[3];
    nearest = Math.min(nearest, Math.hypot(x - px, y - py));
  }
  return nearest;
}

function testPointSegmentDistance(
  point: { x: number; y: number },
  start: { x: number; y: number },
  end: { x: number; y: number },
) {
  const dx = end.x - start.x,
    dy = end.y - start.y,
    length = dx * dx + dy * dy;
  const t = length
    ? Math.max(
        0,
        Math.min(
          1,
          ((point.x - start.x) * dx + (point.y - start.y) * dy) / length,
        ),
      )
    : 0;
  return Math.hypot(point.x - start.x - t * dx, point.y - start.y - t * dy);
}

function testSegmentHitsBox(
  a: { x: number; y: number },
  b: { x: number; y: number },
  box: LabelBox,
): boolean {
  let lo = 0,
    hi = 1;
  for (const [start, delta, min, max] of [
    [a.x, b.x - a.x, box.minX, box.maxX],
    [a.y, b.y - a.y, box.minY, box.maxY],
  ]) {
    if (!delta) {
      if (start < min || start > max) return false;
      continue;
    }
    const t1 = (min - start) / delta,
      t2 = (max - start) / delta;
    lo = Math.max(lo, Math.min(t1, t2));
    hi = Math.min(hi, Math.max(t1, t2));
    if (lo > hi) return false;
  }
  return true;
}

function ontologyLabelFixture() {
  const layout = layoutDomainGraph(typedGraph());
  const customer = {
    ...layout.nodes.find((node) => node.id === "page:customer")!,
    x: 690,
    y: 278,
    r: 31,
  };
  const order = {
    ...layout.nodes.find((node) => node.id === "page:order")!,
    x: 700,
    y: 378,
    r: 31,
  };
  const table = {
    ...layout.nodes.find((node) => node.id === "table:acme.sales.customers")!,
    x: 590,
    y: 286,
    r: 22,
  };
  const centre = {
    ...layout.nodes.find((node) => node.type === "domain")!,
    x: 535,
    y: 346,
    r: 15,
  };
  layout.nodes = [customer, order, table, centre];
  const edges: DomainGraph["edges"] = [
    { type: "membership", from: centre.id, to: table.id },
    {
      type: "relationship",
      from: customer.id,
      to: order.id,
      relationship: { name: "pages/2", label: "Places" },
    },
    {
      type: "relationship",
      from: order.id,
      to: customer.id,
      relationship: { name: "pages/1", label: "Placed by" },
    },
  ];
  return {
    layout,
    paths: relationshipPaths(layout, edges),
    edges,
    customer,
    order,
    table,
  };
}

// The loader creates a separate domain, but does not assign its tag to assets.
// Tables and the function therefore enter this graph through class mappings.
function seededOntologyGraph(
  reverseRelationshipIds = false,
  includeLongProperty = false,
): DomainGraph {
  const demo = create(DomainSchema, {
    name: "domains/ontology-demo",
    domainId: "ontology-demo",
    tagKey: "ontology-demo",
  });
  const id = (n: number) =>
    `10000000-0000-4000-8000-${String(n).padStart(12, "0")}`;
  const resource = (n: number) => `pages/${id(n)}`;
  const make = (
    n: number,
    displayName: string,
    pageType: string,
    fields: MessageInitShape<typeof PageSummarySchema> = {},
  ) =>
    create(PageSummarySchema, {
      name: resource(n),
      displayName,
      pageType,
      domain: demo.name,
      ...fields,
    });
  const pages = [
    make(1, "Party", "CLASS"),
    make(2, "Customer", "CLASS"),
    make(3, "Order", "CLASS"),
    make(10, "Customer name", "PROPERTY", {
      appliesTo: resource(2),
      datatype: "STRING",
      dataMapping: {
        assetType: "ASSET_TYPE_UC_TABLE",
        assetId: "acme_enterprise.sales.customers",
      },
      column: "customer_name",
    }),
    make(11, "Customer email", "PROPERTY", {
      appliesTo: resource(2),
      datatype: "STRING",
      dataMapping: {
        assetType: "ASSET_TYPE_UC_TABLE",
        assetId: "acme_enterprise.sales.customers",
      },
      column: "email",
    }),
    make(12, "Loyalty tier", "PROPERTY", {
      appliesTo: resource(2),
      datatype: "STRING",
    }),
    make(13, "Order total", "PROPERTY", {
      appliesTo: resource(3),
      datatype: "DECIMAL",
      dataMapping: {
        assetType: "ASSET_TYPE_UC_TABLE",
        assetId: "acme_enterprise.sales.orders",
      },
    }),
    make(14, "Order date", "PROPERTY", {
      appliesTo: resource(3),
      datatype: "DATETIME",
      dataMapping: {
        assetType: "ASSET_TYPE_UC_TABLE",
        assetId: "acme_enterprise.sales.orders",
      },
      column: "order_ts",
    }),
    make(15, "Order margin", "PROPERTY", {
      appliesTo: resource(3),
      datatype: "INT",
      dataMapping: {
        assetType: "ASSET_TYPE_UC_TABLE",
        assetId: "acme_enterprise.sales.order_margins",
      },
    }),
    make(reverseRelationshipIds ? 20 : 21, "Placed by", "RELATIONSHIP", {
      origin: resource(3),
      destination: resource(2),
      cardinality: "MANY_TO_ONE",
    }),
    make(reverseRelationshipIds ? 21 : 20, "Places", "RELATIONSHIP", {
      origin: resource(2),
      destination: resource(3),
      cardinality: "ONE_TO_MANY",
    }),
    make(22, "Related party", "RELATIONSHIP", {
      origin: resource(3),
      destination: resource(1),
      cardinality: "MANY_TO_ONE",
    }),
    make(30, "Ontology demo guide", "DEFAULT"),
  ];
  if (includeLongProperty)
    pages.push(
      make(31, "Long property name ".repeat(11).slice(0, 200), "PROPERTY", {
        appliesTo: resource(2),
        datatype: "STRING",
        description: "Long description ".repeat(125).slice(0, 2000),
      }),
    );
  const links: PageLinkRef[] = [
    {
      pageId: id(2),
      category: "CHILD_OF",
      assetType: "ASSET_TYPE_ACCOUNT_PAGE",
      assetId: id(1),
    },
    {
      pageId: id(2),
      category: "DATA_MAPPING",
      assetType: "ASSET_TYPE_UC_TABLE",
      assetId: "acme_enterprise.sales.customers",
    },
    {
      pageId: id(3),
      category: "DATA_MAPPING",
      assetType: "ASSET_TYPE_UC_TABLE",
      assetId: "acme_enterprise.sales.order_margins",
    },
    {
      pageId: id(3),
      category: "DATA_MAPPING",
      assetType: "ASSET_TYPE_UC_TABLE",
      assetId: "acme_enterprise.sales.orders",
    },
  ];
  return buildDomainGraph(demo, [], [], pages, links);
}

// Reconstruct the customers showcase from its source spec and ontology import.
// Page ties use the server ordering with seeded UUIDs.
function customersOntologyShowcase(seed: number): DomainGraph {
  const spec = readFileSync(
    resolve(
      process.cwd(),
      "../../examples/knowledge-demo/data/showcase_spec.toml",
    ),
    "utf8",
  );
  const block = (name: string) =>
    spec.match(new RegExp(`^${name} = \\[\\n([\\s\\S]*?)^\\]`, "m"))![1];
  const rows = (name: string) =>
    block(name)
      .split("\n")
      .filter((line) => line.trim().startsWith("{"));
  const text = (line: string, key: string) =>
    line.match(new RegExp(`\\b${key} = "([^"]*)"`))?.[1] ?? "";
  const list = (line: string, key: string) =>
    [
      ...(
        line.match(new RegExp(`\\b${key} = \\[([^\\]]*)\\]`))?.[1] ?? ""
      ).matchAll(/"([^"]*)"/g),
    ].map((m) => m[1]);
  const shortsBlock = spec.split("[shorts]\n")[1].split("\n[domains]")[0];
  const shortNames = new Map(
    [...shortsBlock.matchAll(/^([A-Z]+) = "([^"]+)"/gm)].map((m) => [
      m[1],
      `acme_enterprise.${m[2]}`,
    ]),
  );
  const customerShorts = [
    ...spec.match(/^"customers" = \[([^\]]*)\]/m)![1].matchAll(/"([^"]*)"/g),
  ].map((m) => m[1]);
  const full = (short: string) => shortNames.get(short)!;
  const random = seededRandom(seed);
  const uuid = () => {
    const digits = Array.from({ length: 32 }, () =>
      Math.floor(random() * 16).toString(16),
    );
    digits[12] = "4";
    digits[16] = (8 + (parseInt(digits[16], 16) % 4)).toString(16);
    return `${digits.slice(0, 8).join("")}-${digits.slice(8, 12).join("")}-${digits.slice(12, 16).join("")}-${digits.slice(16, 20).join("")}-${digits.slice(20).join("")}`;
  };
  const graphAssets = customerShorts
    .map(full)
    .sort()
    .map((name) => table(name));
  const demo = create(DomainSchema, {
    name: "domains/customers",
    domainId: "customers",
    tagKey: "customers",
  });
  const definitions = [
    ...rows("curated_pages")
      .filter((line) => text(line, "domain") === "customers")
      .map((line, i) => ({
        key: `curated${i}`,
        name: text(line, "display_name"),
        type: "DEFAULT",
        time: i,
        fields: {},
      })),
    ...["Customer", "Order", "Product", "Retail customer", "Supplier"].map(
      (name, i) => ({
        key: name,
        name,
        type: "CLASS",
        time: 100 + Math.floor(i / 2),
        fields: {},
      }),
    ),
    { key: "Churn", name: "Churn", type: "DEFAULT", time: 200, fields: {} },
    ...[
      ["Account tier", "Customer"],
      ["List price", "Product"],
      ["Order total", "Order"],
      ["Risk tier", "Supplier"],
      ["Test account", "Customer"],
    ].map(([name, appliesTo], i) => ({
      key: name,
      name,
      type: "PROPERTY",
      time: 300 + Math.floor(i / 2),
      fields: { appliesTo },
    })),
    ...[
      ["bought by", "Order", "Customer"],
      ["featured on", "Product", "Order"],
      ["ordered by", "Order", "Customer"],
      ["placed by", "Order", "Customer"],
      ["supplies", "Supplier", "Product"],
    ].map(([name, origin, destination], i) => ({
      key: name,
      name,
      type: "RELATIONSHIP",
      time: 400 + Math.floor(i / 2),
      fields: { origin, destination },
    })),
  ].map((def) => ({ ...def, id: uuid() }));
  const ids = new Map(definitions.map((def) => [def.key, def.id]));
  const resource = (name: string) => `pages/${ids.get(name)!}`;
  const pages = definitions
    .sort((a, b) => a.time - b.time || a.id.localeCompare(b.id))
    .map((def) => {
      const fields = def.fields as {
        appliesTo?: string;
        origin?: string;
        destination?: string;
      };
      return create(PageSummarySchema, {
        name: `pages/${def.id}`,
        displayName: def.name,
        pageType: def.type,
        domain: demo.name,
        ...(fields.appliesTo ? { appliesTo: resource(fields.appliesTo) } : {}),
        ...(fields.origin
          ? {
              origin: resource(fields.origin),
              destination: resource(fields.destination!),
            }
          : {}),
      });
    });
  const pageLinks: PageLinkRef[] = [];
  const add = (
    key: string,
    category: string,
    assetType: string,
    assetId: string,
  ) => pageLinks.push({ pageId: ids.get(key)!, category, assetType, assetId });
  const curated = rows("curated_pages").filter(
    (line) => text(line, "domain") === "customers",
  );
  for (const page of pages) {
    const key = definitions.find((def) => `pages/${def.id}` === page.name)!.key;
    if (key.startsWith("curated")) {
      const index = Number(key.slice(7)),
        row = curated[index];
      for (const short of list(row, "tables"))
        add(key, "RELATED_ASSETS", "ASSET_TYPE_UC_TABLE", full(short));
      if (index % 2 === 0)
        add(
          key,
          "RELATED_ASSETS",
          "ASSET_TYPE_ACCOUNT_PAGE",
          ids.get(`curated${index + 1}`)!,
        );
    }
    if (key === "Retail customer")
      add(key, "CHILD_OF", "ASSET_TYPE_ACCOUNT_PAGE", ids.get("Customer")!);
    const mapping: Record<string, string> = {
      Customer: full("CUS"),
      Order: full("O"),
      Product: full("PROD"),
      Supplier: full("SUP"),
    };
    if (mapping[key])
      add(key, "DATA_MAPPING", "ASSET_TYPE_UC_TABLE", mapping[key]);
  }
  return buildDomainGraph(demo, graphAssets, [], pages, pageLinks);
}

function calloutBenchmarkGraph(classes: number, tables: number): DomainGraph {
  const nodes: DomainGraph["nodes"] = [
    {
      id: "domain:d",
      ref: "d",
      type: "domain",
      name: "d",
      fullName: "d",
      degree: 0,
      otherLinks: 0,
    },
  ];
  const edges: DomainGraph["edges"] = [];
  for (let i = 0; i < classes; i++) {
    nodes.push({
      id: `page:c${i}`,
      ref: `c${i}`,
      type: "page",
      name: `Class ${i}`,
      fullName: `pages/c${i}`,
      pageType: "CLASS",
      degree: 0,
      otherLinks: 0,
    });
    edges.push({ type: "membership", from: "domain:d", to: `page:c${i}` });
  }
  for (let i = 0; i < tables; i++) {
    nodes.push({
      id: `table:t${i}`,
      ref: `t${i}`,
      type: "table",
      name: `table_number_${i}`,
      fullName: `a.b.table_number_${i}`,
      degree: 0,
      otherLinks: 0,
    });
    edges.push({ type: "membership", from: "domain:d", to: `table:t${i}` });
  }
  for (let i = 0; i < classes; i++) {
    const j = (i + 1) % classes,
      k = (i + 7) % classes;
    edges.push(
      {
        type: "relationship",
        from: `page:c${i}`,
        to: `page:c${j}`,
        relationship: { name: `pages/r${i}`, label: `Relates to ${i}` },
      },
      {
        type: "relationship",
        from: `page:c${j}`,
        to: `page:c${i}`,
        relationship: { name: `pages/ri${i}`, label: `Related from ${i}` },
      },
      {
        type: "relationship",
        from: `page:c${i}`,
        to: `page:c${k}`,
        relationship: { name: `pages/s${i}`, label: `Skips ${i}` },
      },
      {
        type: "relationship",
        from: `page:c${k}`,
        to: `page:c${i}`,
        relationship: { name: `pages/si${i}`, label: `Skipped by ${i}` },
      },
    );
  }
  for (const node of nodes)
    node.degree = edges.filter(
      (edge) => edge.from === node.id || edge.to === node.id,
    ).length;

  return { nodes, edges };
}

describe("relationship paths and labels", () => {
  it("keeps node and inline label sets unchanged by callout history on pan and zoom", async () => {
    const failures: string[] = [];
    let frames = 0;
    let framesWithCallouts = 0;
    let fallbackFlips = 0;
    let freshVisibilityChecks = 0;
    const ids = (labels: ReturnType<typeof cullRelationshipLabels>) =>
      labels.map((label) => label.id).sort();
    const exercise = (
      graph: DomainGraph,
      selected: string | null,
      viewport: { width: number; height: number },
      initialView: { x: number; y: number; scale: number },
      obstacles: LabelBox[],
      name: string,
    ) => {
      const layout = layoutDomainGraph(graph),
        paths = relationshipPaths(layout, graph.edges);
      const frame = (
        view: typeof initialView,
        previous: ReturnType<typeof cullRelationshipLabels>,
      ) => {
        const place = (
          history: typeof previous,
          excludedCalloutIds: ReadonlySet<string>,
        ) => {
          const reservation = reservePriorityGraphLabels(
            layout,
            graph.edges,
            paths,
            view,
            selected,
            viewport,
            obstacles,
            history,
            excludedCalloutIds,
          );
          const nodes = cullGraphLabels(
            layout,
            graph.edges,
            view,
            selected,
            viewport,
            [...obstacles, ...reservation.obstacles],
          );
          const inlineWork = {
            candidates: reservation.used,
            start: reservation.used,
            reserved: reservation.reserved,
            excludedCalloutIds,
          };
          const inline = cullRelationshipLabels(
            paths,
            layout,
            view,
            nodes,
            viewport,
            obstacles,
            graph.edges,
            inlineWork,
            history,
            selected,
          );
          return { nodes, inline, inlineUsed: inlineWork.candidates };
        };
        const exclusions = previous.filter((label) => label.callout);
        const inlineHistory = previous.filter((label) => !label.callout);
        const exclusionIds = new Set(exclusions.map((label) => label.id));
        const actual = place(previous, exclusionIds);
        // Same inline history and identity exclusions, with no callout geometry.
        const reference = place(
          inlineHistory.map((label) => ({ ...label })),
          new Set(exclusionIds),
        );
        frames++;
        if (previous.some((label) => label.callout)) framesWithCallouts++;
        if (
          JSON.stringify(ids(actual.nodes)) !==
          JSON.stringify(ids(reference.nodes))
        )
          failures.push(
            `${name} view=${JSON.stringify(view)} node actual=${JSON.stringify(ids(actual.nodes))} reference=${JSON.stringify(ids(reference.nodes))}`,
          );
        if (
          JSON.stringify(ids(actual.inline)) !==
          JSON.stringify(ids(reference.inline))
        )
          failures.push(
            `${name} view=${JSON.stringify(view)} inline actual=${JSON.stringify(ids(actual.inline))} reference=${JSON.stringify(ids(reference.inline))}`,
          );
        const flips: string[] = [];
        const recoveryShares = new Map<string, number>();
        const result = addRelationshipCallouts(
          paths,
          layout,
          view,
          actual.nodes,
          actual.inline,
          viewport,
          obstacles,
          {
            candidates: 0,
            previous,
            selectedId: selected,
            inlineUsed: actual.inlineUsed,
            edges: graph.edges,
            fallbackFlips: flips,
            recoveryShares,
          },
        );
        fallbackFlips += flips.length;
        for (const id of flips)
          if (!exclusions.some((label) => label.id === id))
            failures.push(`${name} unexpected fallback ${id}`);
        // A fresh frame uses the same exclusion-only node and inline layout.
        const freshLabels = addRelationshipCallouts(
          paths,
          layout,
          view,
          reference.nodes,
          reference.inline,
          viewport,
          obstacles,
          {
            candidates: 0,
            selectedId: selected,
            inlineUsed: reference.inlineUsed,
            edges: graph.edges,
          },
        );
        const relationshipIds = new Set(
          paths
            .filter((path) => path.edge.type === "relationship")
            .map((path) => directedEdgeId(path.edge)),
        );
        const relationshipCount = (labels: typeof result) =>
          labels.filter((label) => relationshipIds.has(label.id)).length;
        if (relationshipCount(result) < relationshipCount(freshLabels))
          failures.push(
            `${name} history relationships=${relationshipCount(result)} fresh=${relationshipCount(freshLabels)}`,
          );
        for (const prior of exclusions.filter(
          (label) => !result.some((item) => item.id === label.id),
        )) {
          freshVisibilityChecks++;
          // Keep every placed box fixed and use this label's production share
          // of the shared recovery budget.
          const fixed = addRelationshipCallouts(
            paths,
            layout,
            view,
            actual.nodes,
            result,
            viewport,
            obstacles,
            {
              candidates: 0,
              selectedId: selected,
              onlyId: prior.id,
              maxCandidates: recoveryShares.get(prior.id) ?? 0,
              edges: graph.edges,
            },
          );
          if (fixed.some((label) => label.id === prior.id))
            failures.push(
              `${name} fixed-label fresh search finds ${prior.text}`,
            );
        }
        return result;
      };
      const initial = frame(initialView, []);
      let previous = initial;
      for (let step = 1; step <= 10; step++) {
        previous = frame(
          { ...initialView, x: initialView.x + step * 4 },
          previous,
        );
      }
      for (const direction of [1, -1]) {
        previous = initial;
        for (let step = 1; step <= 5; step++) {
          const scale = initialView.scale * 1.05 ** (direction * step);
          const view = {
            scale,
            x:
              viewport.width / 2 -
              ((viewport.width / 2 - initialView.x) / initialView.scale) *
                scale,
            y:
              viewport.height / 2 -
              ((viewport.height / 2 - initialView.y) / initialView.scale) *
                scale,
          };
          previous = frame(view, previous);
        }
      }
    };
    for (let seed = 1; seed <= 20; seed++) {
      const graph = customersOntologyShowcase(seed),
        layout = layoutDomainGraph(graph);
      const order = layout.nodes.find(
        (node) => node.name === "Order" && node.pageType === "CLASS",
      )!;
      for (const selected of [null, order.id]) {
        const viewport = { width: selected ? 656 : 944, height: 512 };
        const view = fitGraphView(
          layout,
          viewport,
          { width: 0, height: 0 },
          CONTROLS_RESERVE,
        );
        const obstacles = [
          { minX: 0, maxX: 80, minY: 467, maxY: 512 },
          {
            minX: viewport.width - 64,
            maxX: viewport.width,
            minY: 368,
            maxY: 512,
          },
        ];
        exercise(
          graph,
          selected,
          viewport,
          view,
          obstacles,
          `customer seed=${seed} selected=${!!selected}`,
        );
        await new Promise<void>((resolve) => setTimeout(resolve, 0));
      }
    }
    for (const [classes, tables] of [
      [6, 8],
      [60, 150],
    ]) {
      const graph = calloutBenchmarkGraph(classes, tables),
        layout = layoutDomainGraph(graph);
      for (const selected of [null, "page:c0"]) {
        const viewport = { width: selected ? 816 : 1104, height: 692 },
          scale = 0.6;
        const view = {
          scale,
          x: viewport.width / 2 - layout.cx * scale,
          y: viewport.height / 2 - layout.cy * scale,
        };
        exercise(
          graph,
          selected,
          viewport,
          view,
          [],
          `benchmark ${classes}/${tables} selected=${!!selected}`,
        );
        await new Promise<void>((resolve) => setTimeout(resolve, 0));
      }
    }
    console.log(
      "CALLOUT-HISTORY-SETS",
      JSON.stringify({
        frames,
        framesWithCallouts,
        fallbackFlips,
        freshVisibilityChecks,
        failures: failures.length,
        examples: failures.slice(0, 12),
      }),
    );
    expect(framesWithCallouts).toBeGreaterThan(0);
    expect(failures).toEqual([]);
  }, 180_000);

  it("does not reduce baseline node or inline labels on the benchmark graphs", () => {
    // Counts are from fa741324 using the complete reservation and culling pipeline.
    const cases = [
      {
        classes: 6,
        tables: 8,
        selected: false,
        nodes: [15, 15, 15, 15],
        inline: [0, 3, 7, 20],
      },
      {
        classes: 6,
        tables: 8,
        selected: true,
        nodes: [15, 15, 15, 15],
        inline: [2, 5, 8, 21],
      },
      {
        classes: 60,
        tables: 150,
        selected: false,
        nodes: [169, 5, 1, 1],
        inline: [4, 89, 24, 0],
      },
      {
        classes: 60,
        tables: 150,
        selected: true,
        nodes: [160, 1, 1, 1],
        inline: [8, 68, 0, 0],
      },
    ];
    const counts: {
      classes: number;
      tables: number;
      selected: boolean;
      scale: number;
      nodes: number;
      inline: number;
      total: number;
    }[] = [];
    for (const group of cases) {
      const { nodes, edges } = calloutBenchmarkGraph(
        group.classes,
        group.tables,
      );
      const layout = layoutDomainGraph({ nodes, edges }),
        paths = relationshipPaths(layout, edges);
      const selected = group.selected ? "page:c0" : null;
      const viewport = { width: selected ? 816 : 1104, height: 692 };
      for (const [index, scale] of [0.3, 0.6, 1, 2].entries()) {
        const view = {
          scale,
          x: viewport.width / 2 - layout.cx * scale,
          y: viewport.height / 2 - layout.cy * scale,
        };
        const reservation = reservePriorityGraphLabels(
          layout,
          edges,
          paths,
          view,
          selected,
          viewport,
          [],
          [],
        );
        const nodeLabels = cullGraphLabels(
          layout,
          edges,
          view,
          selected,
          viewport,
          reservation.obstacles,
        );
        const inline = cullRelationshipLabels(
          paths,
          layout,
          view,
          nodeLabels,
          viewport,
          [],
          edges,
          {
            candidates: reservation.used,
            start: reservation.used,
            reserved: reservation.reserved,
          },
          [],
          selected,
        );
        const labels = addRelationshipCallouts(
          paths,
          layout,
          view,
          nodeLabels,
          inline,
          viewport,
          [],
          { candidates: 0, selectedId: selected },
        );
        const repaired = repairSelectedNodeLabels(
          layout,
          view,
          selected,
          nodeLabels,
          labels,
          viewport,
          [],
        );
        expect(
          repaired.length,
          `${group.classes}/${group.tables} selected=${group.selected} scale=${scale} nodes`,
        ).toBeGreaterThanOrEqual(group.nodes[index]);
        expect(
          labels.filter((label) => !label.callout).length,
          `${group.classes}/${group.tables} selected=${group.selected} scale=${scale} inline`,
        ).toBeGreaterThanOrEqual(group.inline[index]);
        expect(labels.slice(0, inline.length)).toEqual(inline);
        counts.push({
          classes: group.classes,
          tables: group.tables,
          selected: group.selected,
          scale,
          nodes: repaired.length,
          inline: inline.length,
          total: labels.length,
        });
      }
    }
    console.log("BENCHMARK-COUNTS", JSON.stringify(counts));
  }, 120_000);

  it("shows customer ontology relationships at fit across 20 UUID seeds", () => {
    const failures: string[] = [];
    let crossings = 0;
    let comparedCallouts = 0;
    for (let seed = 1; seed <= 20; seed++) {
      const graph = customersOntologyShowcase(seed);
      const layout = layoutDomainGraph(graph),
        paths = relationshipPaths(layout, graph.edges);
      const rels = paths.filter((path) => path.edge.type === "relationship");
      expect(rels).toHaveLength(5);
      expect(
        graph.nodes.filter((node) => node.pageType === "CLASS"),
      ).toHaveLength(5);
      const selectedNodes = ["Customer", "Order"].map((name) =>
        layout.nodes.find(
          (node) => node.name === name && node.pageType === "CLASS",
        )!,
      );
      for (const size of [
        { full: 1104, dock: 816, height: 692 },
        { full: 944, dock: 656, height: 512 },
      ]) {
        const frame = (
          width: number,
          selectedId: string | null,
          previous: ReturnType<typeof cullRelationshipLabels>,
        ) => {
          const viewport = { width, height: size.height },
            view = fitGraphView(
              layout,
              viewport,
              { width: 0, height: 0 },
              CONTROLS_RESERVE,
            );
          const obstacles = [
            { minX: 0, maxX: 80, minY: size.height - 45, maxY: size.height },
            {
              minX: width - 64,
              maxX: width,
              minY: size.height - 144,
              maxY: size.height,
            },
          ];
          const reservation = reservePriorityGraphLabels(
            layout,
            graph.edges,
            paths,
            view,
            selectedId,
            viewport,
            obstacles,
            previous,
          );
          const nodes = cullGraphLabels(
            layout,
            graph.edges,
            view,
            selectedId,
            viewport,
            [...obstacles, ...reservation.obstacles],
          );
          const work = {
            candidates: reservation.used,
            start: reservation.used,
            reserved: reservation.reserved,
          };
          const inline = cullRelationshipLabels(
            paths,
            layout,
            view,
            nodes,
            viewport,
            obstacles,
            graph.edges,
            work,
            previous,
            selectedId,
          );
          const audit: CalloutSearchAudit[] = [];
          const retryAudit: CalloutSearchAudit[] = [];
          const calloutWork = {
            candidates: 0,
            previous,
            selectedId,
            audit,
            retryAudit,
            retryAccepted: false,
          };
          const labels = addRelationshipCallouts(
            paths,
            layout,
            view,
            nodes,
            inline,
            viewport,
            obstacles,
            calloutWork,
          );
          if (seed <= 4) {
            const regularWork = {
              candidates: 0,
              previous,
              selectedId,
              maxBoundaryCandidates: 0,
            };
            const regular = addRelationshipCallouts(
              paths,
              layout,
              view,
              nodes,
              inline,
              viewport,
              obstacles,
              regularWork,
            );
            expect(
              calloutWork.candidates - regularWork.candidates,
            ).toBeLessThanOrEqual(1600);
            for (const item of regular.filter((label) => label.callout)) {
              comparedCallouts++;
              expect(labels.find((label) => label.id === item.id)).toEqual(
                item,
              );
            }
            if (seed === 1 && width === 944 && selectedId === null) {
              expect(
                regular.find((label) => label.text === "featured on"),
              ).toBeUndefined();
              expect(
                labels.find((label) => label.text === "featured on"),
              ).toBeDefined();
            }
          }
          expect(labels.slice(0, inline.length)).toEqual(inline);
          expect(calloutWork.candidates).toBeLessThanOrEqual(
            RELATIONSHIP_CALLOUT_CANDIDATE_BUDGET,
          );
          const wanted = rels;
          for (const path of wanted) {
            const matches = labels.filter(
              (label) => label.id === path.edge.relationship!.name,
            );
            if (matches.length !== 1) {
              failures.push(
                `seed=${seed} viewport=${width}x${size.height} selected=${selectedId ? layout.nodes.find((node) => node.id === selectedId)?.name : "none"} label=${path.edge.relationship!.label} count=${matches.length}`,
              );
              continue;
            }
            const label = matches[0],
              own = distanceToCurve(path.d, label.x, label.y) * view.scale;
            if (
              own > (label.callout ? RELATIONSHIP_CALLOUT_MAX_PX + 0.1 : 20.1)
            )
              failures.push(
                `seed=${seed} viewport=${width}x${size.height} label=${label.text} own=${own}`,
              );
            if (label.callout) {
              expect(label.leader).toBeDefined();
              const leader = label.leader!;
              expect(
                distanceToCurve(path.d, leader.x, leader.y) * view.scale,
              ).toBeLessThanOrEqual(1);
              const start = {
                x: leader.x * view.scale + view.x,
                y: leader.y * view.scale + view.y,
              };
              const end = {
                x: leader.endX * view.scale + view.x,
                y: leader.endY * view.scale + view.y,
              };
              for (const node of layout.nodes) {
                const center = {
                  x: node.x * view.scale + view.x,
                  y: node.y * view.scale + view.y,
                };
                expect(
                  testPointSegmentDistance(center, start, end),
                  `${seed}: ${label.text} leader crosses ${node.name}`,
                ).toBeGreaterThanOrEqual(node.r * view.scale - 1e-6);
              }
              const hits = [
                ...nodes,
                ...labels.filter((item) => item !== label),
              ].filter((other) =>
                testSegmentHitsBox(start, end, other.box),
              ).length;
              crossings += hits;
              for (const other of labels.filter(
                (item) => !item.callout && item.id !== label.id,
              )) {
                const otherPath = rels.find(
                  (item) => item.edge.relationship?.name === other.id,
                );
                if (
                  otherPath &&
                  ((otherPath.edge.from === path.edge.from &&
                    otherPath.edge.to === path.edge.to) ||
                    (otherPath.edge.from === path.edge.to &&
                      otherPath.edge.to === path.edge.from))
                ) {
                  expect(testSegmentHitsBox(start, end, other.box)).toBe(false);
                }
              }
              const search = (
                calloutWork.retryAccepted ? retryAudit : audit
              ).find((item) => item.id === label.id)!;
              expect(search?.chosen?.crossings).toBe(hits);
              expect(hits).toBe(
                Math.min(...search.candidates.map((item) => item.crossings)),
              );
            }
            if (
              label.box.minX < 0 ||
              label.box.minY < 0 ||
              label.box.maxX > width ||
              label.box.maxY > size.height ||
              obstacles.some((box) => boxesIntersect(label.box, box))
            )
              failures.push(
                `seed=${seed} viewport=${width}x${size.height} label=${label.text} outside-or-overlay`,
              );
            for (const other of [
              ...nodes,
              ...labels.filter((item) => item !== label),
            ])
              if (boxesIntersect(label.box, other.box))
                failures.push(
                  `seed=${seed} viewport=${width}x${size.height} label=${label.text} overlaps=${other.text}`,
                );
            for (const node of layout.nodes) {
              const x = node.x * view.scale + view.x,
                y = node.y * view.scale + view.y;
              const dx = Math.max(label.box.minX - x, 0, x - label.box.maxX),
                dy = Math.max(label.box.minY - y, 0, y - label.box.maxY);
              if (Math.hypot(dx, dy) < node.r * view.scale - 1e-6)
                failures.push(
                  `seed=${seed} viewport=${width}x${size.height} label=${label.text} covers=${node.name}`,
                );
            }
            if (!label.callout)
              for (const other of paths.filter((item) => item !== path))
                if (
                  distanceToCurve(other.d, label.x, label.y) * view.scale +
                    0.1 <
                  own
                )
                  failures.push(
                    `seed=${seed} viewport=${width}x${size.height} label=${label.text} nearer-other-path`,
                  );
            if (
              !label.callout &&
              label.leader &&
              Math.hypot(
                label.leader.endX - label.leader.x,
                label.leader.endY - label.leader.y,
              ) *
                view.scale >
                20 + 1e-6
            )
              failures.push(
                `seed=${seed} viewport=${width}x${size.height} label=${label.text} leader-too-long`,
              );
          }
          expect(work.candidates).toBeLessThanOrEqual(2000);
          return labels;
        };
        frame(size.full, null, []);
        for (const selected of selectedNodes) frame(size.dock, selected.id, []);
      }
    }
    expect(comparedCallouts).toBeGreaterThan(0);
    console.log("CUSTOMERS-CROSSINGS", crossings);
    if (failures.length)
      console.error("CUSTOMERS-FAILURES", JSON.stringify(failures));
    expect(failures).toEqual([]);
  }, 30_000);

  it("keeps customer callouts stable when valid and searches fairly when invalid", () => {
    const failures: string[] = [];
    const stats = {
      compared: 0,
      pans: 0,
      zooms: 0,
      missing: 0,
      fallbackFlips: 0,
      retries: 0,
      accepted: 0,
      validMoved: 0,
      invalidMapped: 0,
      mappedCrossing: 0,
      retryBlocked: 0,
      missingAudit: 0,
      maxJump: 0,
    };
    for (let seed = 1; seed <= 20; seed++) {
      const graph = customersOntologyShowcase(seed),
        layout = layoutDomainGraph(graph),
        paths = relationshipPaths(layout, graph.edges);
      const order = layout.nodes.find(
        (node) => node.name === "Order" && node.pageType === "CLASS",
      )!;
      for (const selected of [null, order.id]) {
        const viewport = { width: selected ? 656 : 944, height: 512 },
          fit = fitGraphView(
            layout,
            viewport,
            { width: 0, height: 0 },
            CONTROLS_RESERVE,
          );
        const obstacles = [
          {
            minX: 0,
            maxX: 80,
            minY: viewport.height - 45,
            maxY: viewport.height,
          },
          {
            minX: viewport.width - 64,
            maxX: viewport.width,
            minY: viewport.height - 144,
            maxY: viewport.height,
          },
        ];
        const frame = (
          view: typeof fit,
          previous: ReturnType<typeof cullRelationshipLabels>,
        ) => {
          const inlineHistory = previous.filter((label) => !label.callout);
          const excludedCalloutIds = new Set(
            previous.filter((label) => label.callout).map((label) => label.id),
          );
          const reservation = reservePriorityGraphLabels(
            layout,
            graph.edges,
            paths,
            view,
            selected,
            viewport,
            obstacles,
            inlineHistory,
            excludedCalloutIds,
          );
          const nodes = cullGraphLabels(
            layout,
            graph.edges,
            view,
            selected,
            viewport,
            [...obstacles, ...reservation.obstacles],
          );
          const work = {
            candidates: reservation.used,
            start: reservation.used,
            reserved: reservation.reserved,
            excludedCalloutIds,
          };
          const inline = cullRelationshipLabels(
            paths,
            layout,
            view,
            nodes,
            viewport,
            obstacles,
            graph.edges,
            work,
            inlineHistory,
            selected,
          );
          const audit: CalloutSearchAudit[] = [],
            retryAudit: CalloutSearchAudit[] = [];
          const fallbackFlips: string[] = [];
          const extra = {
            candidates: 0,
            previous,
            selectedId: selected,
            audit,
            retryAudit,
            retries: 0,
            retryAccepted: false,
            fallbackFlips,
            inlineUsed: work.candidates,
            edges: graph.edges,
          };
          const labels = addRelationshipCallouts(
            paths,
            layout,
            view,
            nodes,
            inline,
            viewport,
            obstacles,
            extra,
          );
          stats.retries += extra.retries;
          stats.accepted += Number(extra.retryAccepted);
          expect(extra.retries).toBeLessThanOrEqual(1);
          if (extra.retries) {
            const firstCount = audit.filter((search) => search.chosen).length;
            const freshCount = retryAudit.filter(
              (search) => search.chosen,
            ).length;
            expect(extra.retryAccepted).toBe(freshCount > firstCount);
          }
          expect(work.candidates).toBeLessThanOrEqual(2000);
          expect(extra.candidates).toBeLessThanOrEqual(
            RELATIONSHIP_CALLOUT_FRAME_BUDGET,
          );
          for (const search of audit) {
            const prior = previous.find(
              (label) => label.id === search.id && label.callout,
            );
            if (!prior) continue;
            const mapped = {
              x: prior.x * view.scale + view.x,
              y: prior.y * view.scale + view.y,
            };
            for (const candidate of search.candidates)
              expect(candidate.score).toBeCloseTo(
                Math.hypot(candidate.x - mapped.x, candidate.y - mapped.y),
                6,
              );
          }
          for (const search of extra.retryAccepted ? retryAudit : audit) {
            if (!search.chosen || (!extra.retryAccepted && search.mappedValid))
              continue;
            const bestCrossings = Math.min(
              ...search.candidates.map((candidate) => candidate.crossings),
            );
            const bestScore = Math.min(
              ...search.candidates
                .filter((candidate) => candidate.crossings === bestCrossings)
                .map((candidate) => candidate.score),
            );
            expect(search.chosen.crossings).toBe(bestCrossings);
            expect(search.chosen.score).toBeCloseTo(bestScore, 6);
          }
          return {
            labels,
            audit,
            extra,
            nodes,
            obstacles,
            fresh: () =>
              addRelationshipCallouts(
                paths,
                layout,
                view,
                nodes,
                inline,
                viewport,
                obstacles,
                { candidates: 0, selectedId: selected },
              ),
          };
        };
        const compare = (
          old: ReturnType<typeof frame>,
          next: ReturnType<typeof frame>,
          view: typeof fit,
          operation: string,
        ) => {
          for (const prior of old.labels.filter((label) => label.callout)) {
            const path = paths.find(
              (item) => item.edge.relationship?.name === prior.id,
            )!;
            const fullyVisible = path.points!.every((point) => {
              const x = point.x * view.scale + view.x,
                y = point.y * view.scale + view.y;
              return (
                x >= 0 && x <= viewport.width && y >= 0 && y <= viewport.height
              );
            });
            if (!fullyVisible) continue;
            stats.compared++;
            const current = next.labels.find((label) => label.id === prior.id);
            const search = next.audit.find((item) => item.id === prior.id);
            const context = `seed=${seed} selected=${!!selected} ${operation} ${prior.text}`;
            if (!current) {
              stats.missing++;
              if (search?.mappedValid) {
                const x = prior.x * view.scale + view.x,
                  y = prior.y * view.scale + view.y;
                const width = prior.box.maxX - prior.box.minX;
                const box = {
                  minX: x - width / 2,
                  maxX: x + width / 2,
                  minY: y - 8,
                  maxY: y + 8,
                };
                const blocked =
                  [...next.nodes, ...next.labels].some((label) =>
                    boxesIntersect(label.box, box),
                  ) ||
                  next.labels.some(
                    (label) =>
                      label.leader &&
                      testSegmentHitsBox(
                        {
                          x: label.leader.x * view.scale + view.x,
                          y: label.leader.y * view.scale + view.y,
                        },
                        {
                          x: label.leader.endX * view.scale + view.x,
                          y: label.leader.endY * view.scale + view.y,
                        },
                        box,
                      ),
                  );
                if (!blocked) failures.push(`${context}:valid-mapped-missing`);
              }
              if (next.fresh().some((item) => item.id === prior.id))
                failures.push(`${context}:missing-despite-fresh`);
              continue;
            }
            if (!current.callout) {
              if (next.extra.fallbackFlips.includes(prior.id))
                stats.fallbackFlips++;
              else failures.push(`${context}:unexpected-inline`);
              continue;
            }
            const drift =
              Math.hypot(current.x - prior.x, current.y - prior.y) * view.scale;
            if (drift > 2 + 1e-6) {
              stats[operation.startsWith("pan") ? "pans" : "zooms"]++;
              stats.maxJump = Math.max(stats.maxJump, drift);
              const mapped = search?.candidates[0];
              if (!search) stats.missingAudit++;
              else if (!search.mappedValid) stats.invalidMapped++;
              else if (mapped?.crossings) stats.mappedCrossing++;
              if (search?.mappedValid) {
                const dx = prior.x * view.scale + view.x,
                  dy = prior.y * view.scale + view.y;
                const w = prior.box.maxX - prior.box.minX;
                const box = {
                  minX: dx - w / 2,
                  maxX: dx + w / 2,
                  minY: dy - 8,
                  maxY: dy + 8,
                };
                const blockedAfterRetry =
                  next.extra.retryAccepted &&
                  [
                    ...next.nodes,
                    ...next.labels.filter((l) => l.id !== prior.id),
                  ].some((l) => boxesIntersect(l.box, box));
                if (blockedAfterRetry) stats.retryBlocked++;
                else {
                  stats.validMoved++;
                  failures.push(
                    `${context}:valid-mapped-drift=${drift.toFixed(1)} retry=${next.extra.retryAccepted}`,
                  );
                }
              }
            }
          }
        };
        const initial = frame(fit, []);
        let previous = initial;
        for (let step = 1; step <= 10; step++) {
          const view = { ...fit, x: fit.x + step * 4 };
          const next = frame(view, previous.labels);
          compare(previous, next, view, `pan${step}`);
          previous = next;
        }
        previous = initial;
        for (let step = 1; step <= 5; step++) {
          const scale = fit.scale * 1.05 ** step;
          const view = {
            scale,
            x:
              viewport.width / 2 -
              ((viewport.width / 2 - fit.x) / fit.scale) * scale,
            y:
              viewport.height / 2 -
              ((viewport.height / 2 - fit.y) / fit.scale) * scale,
          };
          const next = frame(view, previous.labels);
          compare(previous, next, view, `zoom${step}`);
          previous = next;
        }
      }
    }
    console.log("CUSTOMERS-STABILITY", JSON.stringify(stats));
    expect(stats.compared).toBeGreaterThan(0);
    expect(stats.retries).toBeGreaterThan(0);
    expect(stats.accepted).toBeGreaterThan(0);
    expect(stats.missingAudit).toBe(0);
    if (failures.length)
      console.error("CUSTOMERS-STABILITY-FAILURES", JSON.stringify(failures));
    expect(failures).toEqual([]);
  }, 120_000);

  it("keeps callout styling when a prior callout enters inline range", () => {
    const layout = layoutDomainGraph(typedGraph());
    const a = {
      ...layout.nodes.find((node) => node.id === "page:customer")!,
      x: 100,
      y: 200,
      r: 15,
    };
    const b = {
      ...layout.nodes.find((node) => node.id === "page:order")!,
      x: 900,
      y: 200,
      r: 15,
    };
    layout.nodes = [a, b];
    const path = {
      edge: {
        type: "relationship" as const,
        from: a.id,
        to: b.id,
        relationship: { name: "pages/callout", label: "Relation" },
      },
      d: "M 115 200 L 885 200",
      points: [
        { x: 115, y: 200 },
        { x: 885, y: 200 },
      ],
      x: 500,
      y: 200,
      bounds: { minX: 115, maxX: 885, minY: 200, maxY: 200 },
    };
    const previous = [
      {
        id: "pages/callout",
        text: "Relation",
        x: 500,
        y: 212,
        anchor: "middle" as const,
        baseline: "central" as const,
        box: { minX: 464, maxX: 536, minY: 204, maxY: 220 },
        curveT: 0.5,
        callout: true as const,
        leader: { x: 500, y: 200, endX: 500, endY: 204 },
      },
    ];
    const work = { candidates: 0 };
    const labels = cullRelationshipLabels(
      [path],
      layout,
      { x: 0, y: 0, scale: 1 },
      [],
      { width: 1000, height: 500 },
      [],
      [],
      work,
      previous,
    );
    expect(labels).toHaveLength(0);
    const callouts = addRelationshipCallouts(
      [path],
      layout,
      { x: 0, y: 0, scale: 1 },
      [],
      labels,
      { width: 1000, height: 500 },
      [],
      { candidates: 0, previous },
    );
    expect(callouts).toHaveLength(1);
    expect(callouts[0].callout).toBe(true);
    expect(callouts[0].leader).toBeDefined();
    expect(callouts[0].x).toBe(previous[0].x);
    expect(callouts[0].y).toBe(previous[0].y);

    const view = { x: 0, y: 0, scale: 1 };
    const viewport = { width: 1000, height: 500 };
    // A valid mapped leader wins over a crossing-free fresh alternative.
    layout.nodes = [a, b];
    const other = {
      id: "other",
      text: "Other",
      x: 500,
      y: 200,
      anchor: "middle" as const,
      baseline: "central" as const,
      box: { minX: 495, maxX: 505, minY: 197, maxY: 202 },
    };
    const audit: CalloutSearchAudit[] = [];
    const contested = addRelationshipCallouts(
      [path],
      layout,
      view,
      [other],
      [],
      viewport,
      [],
      { candidates: 0, previous, audit },
    );
    expect(audit[0].mappedValid).toBe(true);
    expect(audit[0].candidates[0].crossings).toBe(1);
    const freshAudit: CalloutSearchAudit[] = [];
    addRelationshipCallouts([path], layout, view, [other], [], viewport, [], {
      candidates: 0,
      audit: freshAudit,
    });
    expect(
      freshAudit[0].candidates.some((candidate) => candidate.crossings === 0),
    ).toBe(true);
    expect(freshAudit[0].chosen?.crossings).toBe(0);
    expect(
      Math.hypot(
        contested[0].x - previous[0].x,
        contested[0].y - previous[0].y,
      ),
    ).toBeLessThanOrEqual(2);
  });

  it("adds a bounded callout without moving existing labels and culls when no spot fits", () => {
    const layout = layoutDomainGraph(typedGraph());
    const a = {
      ...layout.nodes.find((node) => node.id === "page:customer")!,
      x: 100,
      y: 200,
      r: 15,
    };
    const b = {
      ...layout.nodes.find((node) => node.id === "page:order")!,
      x: 900,
      y: 200,
      r: 15,
    };
    layout.nodes = [a, b];
    const path = {
      edge: {
        type: "relationship" as const,
        from: a.id,
        to: b.id,
        relationship: { name: "pages/callout", label: "Relation" },
      },
      d: "M 115 200 L 885 200",
      points: [
        { x: 115, y: 200 },
        { x: 885, y: 200 },
      ],
      x: 500,
      y: 200,
      bounds: { minX: 115, maxX: 885, minY: 200, maxY: 200 },
    };
    const existing = {
      id: "prior",
      text: "Prior",
      x: 500,
      y: 100,
      anchor: "middle" as const,
      baseline: "central" as const,
      box: { minX: 475, maxX: 525, minY: 92, maxY: 108 },
    };
    const view = { x: 0, y: 0, scale: 1 },
      viewport = { width: 1000, height: 500 };
    const blockedInline = [{ minX: 0, maxX: 1000, minY: 180, maxY: 220 }];
    const work = { candidates: 0 };
    const labels = addRelationshipCallouts(
      [path],
      layout,
      view,
      [],
      [existing],
      viewport,
      blockedInline,
      work,
    );
    expect(labels[0]).toEqual(existing);
    expect(labels).toHaveLength(2);
    expect(labels[1].callout).toBe(true);
    expect(labels[1].leader).toBeDefined();
    expect(
      distanceToCurve(path.d, labels[1].leader!.x, labels[1].leader!.y),
    ).toBeLessThanOrEqual(1);
    expect(
      distanceToCurve(path.d, labels[1].x, labels[1].y),
    ).toBeLessThanOrEqual(RELATIONSHIP_CALLOUT_MAX_PX);
    expect(work.candidates).toBeLessThanOrEqual(
      RELATIONSHIP_CALLOUT_CANDIDATE_BUDGET,
    );
    const full = [{ minX: 0, maxX: 1000, minY: 0, maxY: 500 }];
    expect(
      addRelationshipCallouts(
        [path],
        layout,
        view,
        [],
        [existing],
        viewport,
        full,
        work,
      ),
    ).toEqual([existing]);
    expect(work.candidates).toBeLessThanOrEqual(
      RELATIONSHIP_CALLOUT_CANDIDATE_BUDGET,
    );
    const second = {
      ...path,
      edge: {
        ...path.edge,
        relationship: { name: "pages/another", label: "Another" },
      },
    };
    const one = addRelationshipCallouts(
      [path, second],
      layout,
      view,
      [],
      [existing],
      viewport,
      blockedInline,
    );
    const two = addRelationshipCallouts(
      [second, path],
      layout,
      view,
      [],
      [existing],
      viewport,
      blockedInline,
    );
    expect(one).toEqual(two);
    const offscreen = {
      ...path,
      d: "M -400 200 L -100 200",
      points: [
        { x: -400, y: 200 },
        { x: -100, y: 200 },
      ],
    };
    expect(
      addRelationshipCallouts(
        [offscreen],
        layout,
        view,
        [],
        [existing],
        viewport,
        [],
        work,
      ),
    ).toEqual([existing]);
    expect(work.candidates).toBe(0);
    const hidden = {
      ...offscreen,
      edge: {
        ...offscreen.edge,
        relationship: { name: "pages/hidden", label: "Hidden" },
      },
    };
    const retry = { candidates: 0, previous: [labels[1]], retries: 0 };
    addRelationshipCallouts(
      [path, hidden],
      layout,
      view,
      [],
      [labels[1]],
      viewport,
      [],
      retry,
    );
    expect(retry.retries).toBe(0);
    const partial = {
      ...hidden,
      points: [
        { x: -100, y: 200 },
        { x: 100, y: 200 },
      ],
    };
    addRelationshipCallouts(
      [path, partial],
      layout,
      view,
      [],
      [labels[1]],
      viewport,
      full,
      retry,
    );
    expect(retry.retries).toBe(1);
    const inlineOnly = [
      { minX: 0, maxX: 1000, minY: 0, maxY: 192 },
      { minX: 0, maxX: 1000, minY: 208, maxY: 500 },
      { minX: 0, maxX: 300, minY: 192, maxY: 208 },
      { minX: 700, maxX: 1000, minY: 192, maxY: 208 },
    ];
    const fallbackFlips: string[] = [];
    const fallbackWork = {
      candidates: 0,
      previous: [labels[1]],
      fallbackFlips,
      inlineCandidates: 0,
    };
    const fallback = addRelationshipCallouts(
      [path],
      layout,
      view,
      [],
      [],
      viewport,
      inlineOnly,
      fallbackWork,
    );
    expect(fallback).toHaveLength(1);
    expect(fallback[0].callout).toBeUndefined();
    expect(fallbackFlips).toEqual([path.edge.relationship.name]);
    expect(fallbackWork.inlineCandidates).toBeLessThanOrEqual(2000);
  });

  it("never leaves a relocated prior relationship undrawn while reserving its space", () => {
    const layout = layoutDomainGraph(typedGraph());
    const template = layout.nodes.find((node) => node.id === "page:customer")!;
    const node = (id: string, x: number, y: number, name = id) => ({
      ...template,
      id,
      ref: id,
      name,
      fullName: id,
      x,
      y,
      r: 10,
      degree: 1,
    });
    const hub = node("page:hub", 500, 100),
      hubTarget = node("page:hub-target", 500, 400);
    const mapA = node("page:map-a", 300, 100),
      mapB = node("page:map-b", 300, 400);
    const relA = node("page:rel-a", 100, 250),
      relB = node("page:rel-b", 900, 250);
    const labelNode = node("page:label", 270, 250, "i");
    layout.nodes = [hub, hubTarget, mapA, mapB, relA, relB, labelNode];
    const incident = {
      edge: {
        type: "relationship" as const,
        from: hub.id,
        to: hubTarget.id,
        relationship: { name: "pages/incident", label: "I" },
      },
      d: "M 500 100 L 500 400",
      x: 500,
      y: 250,
      bounds: { minX: 500, maxX: 500, minY: 100, maxY: 400 },
    };
    const mapping = {
      edge: {
        type: "mapping" as const,
        from: mapA.id,
        to: mapB.id,
        id: "prior-mapping",
        label: "M",
      },
      d: "M 300 100 L 300 400",
      x: 300,
      y: 250,
      bounds: { minX: 300, maxX: 300, minY: 100, maxY: 400 },
    };
    const relation = {
      edge: {
        type: "relationship" as const,
        from: relA.id,
        to: relB.id,
        relationship: { name: "pages/prior-relation", label: "R" },
      },
      d: "M 100 250 L 900 250",
      x: 500,
      y: 250,
      bounds: { minX: 100, maxX: 900, minY: 250, maxY: 250 },
    };
    const paths = [mapping, relation, incident],
      edges = paths.map((path) => path.edge);
    const previous = [
      {
        id: "prior-mapping",
        text: "M",
        x: 300,
        y: 250,
        anchor: "middle" as const,
        baseline: "central" as const,
        box: { minX: 293, maxX: 307, minY: 242, maxY: 258 },
        curveT: 0.5,
      },
      {
        id: "pages/prior-relation",
        text: "R",
        x: 500,
        y: 250,
        anchor: "middle" as const,
        baseline: "central" as const,
        box: { minX: 494, maxX: 506, minY: 242, maxY: 258 },
        curveT: 0.5,
      },
    ];
    const obstacles = [
      { minX: 0, maxX: 281.25, minY: 220, maxY: 280 },
      { minX: 314, maxX: 494, minY: 220, maxY: 280 },
      { minX: 506, maxX: 1000, minY: 220, maxY: 280 },
    ];
    const view = { x: 0, y: 0, scale: 1 },
      viewport = { width: 1000, height: 600 };
    const reservation = reservePriorityGraphLabels(
      layout,
      edges,
      paths,
      view,
      hub.id,
      viewport,
      obstacles,
      previous,
    );
    const reservedRelation = reservation.reserved.find(
      (label) => label.id === "pages/prior-relation",
    )!;
    expect(reservedRelation).toBeDefined();
    // Its old position conflicts with the incident label, so it must relocate.
    expect(reservedRelation.x).not.toBe(previous[1].x);
    expect(reservation.obstacles).toContainEqual(reservedRelation.box);
    const nodeLayout = { ...layout, nodes: [labelNode] };
    const before = cullGraphLabels(
      nodeLayout,
      [],
      view,
      null,
      viewport,
      obstacles,
    );
    const after = cullGraphLabels(nodeLayout, [], view, null, viewport, [
      ...obstacles,
      ...reservation.obstacles,
    ]);
    expect(before).toHaveLength(1);
    expect(after).toHaveLength(1);
    expect(boxesIntersect(before[0].box, reservedRelation.box)).toBe(true);
    expect(boxesIntersect(after[0].box, reservedRelation.box)).toBe(false);
    const work = {
      candidates: reservation.used,
      start: reservation.used,
      reserved: reservation.reserved,
    };
    const labels = cullRelationshipLabels(
      paths,
      layout,
      view,
      after,
      viewport,
      obstacles,
      edges,
      work,
      previous,
      hub.id,
    );
    for (const reserved of reservation.reserved)
      expect(labels.map((label) => label.id)).toContain(reserved.id);
    expect(work.candidates).toBeLessThanOrEqual(2000);
  });

  it("retains unrelated prior labels after a selected hub spends the reserve budget", () => {
    const layout = layoutDomainGraph(typedGraph());
    const template = layout.nodes.find((node) => node.id === "page:customer")!;
    const makeNode = (id: string, x: number, y: number, name = id) => ({
      ...template,
      id,
      ref: id,
      name,
      fullName: id,
      x,
      y,
      r: 10,
      degree: 1,
    });
    const hub = makeNode("page:hub", 6500, 6500, "Hub");
    const endpoints = Array.from({ length: 315 }, (_, i) =>
      makeNode(
        `page:fan${i}`,
        6500 + 5000 * Math.cos((i * Math.PI * 2) / 315),
        6500 + 5000 * Math.sin((i * Math.PI * 2) / 315),
      ),
    );
    const unrelated = [
      makeNode("page:relation-a", 500, 500),
      makeNode("page:relation-b", 1500, 500),
      makeNode("page:map-a", 500, 900),
      makeNode("page:map-b", 1500, 1100),
      makeNode("page:new-a", 500, 1100),
      makeNode("page:new-b", 1500, 900),
      makeNode("page:class-a", 500, 1400),
      makeNode("page:class-b", 1500, 1600),
    ];
    const labelNode = makeNode(
      "page:label",
      900,
      500,
      "A long nearby node label",
    );
    layout.nodes = [hub, ...endpoints, ...unrelated, labelNode];
    const edges: DomainGraph["edges"] = [
      ...endpoints.map((node, i) => ({
        type: "relationship" as const,
        from: hub.id,
        to: node.id,
        relationship: { name: `pages/fan${i}`, label: "I" },
      })),
      {
        type: "relationship",
        from: "page:relation-a",
        to: "page:relation-b",
        relationship: { name: "pages/prior-relationship", label: "R" },
      },
      {
        type: "mapping",
        from: "page:map-a",
        to: "page:map-b",
        id: "prior-mapping",
        label: "M",
      },
      {
        type: "class-link",
        from: "page:class-a",
        to: "page:class-b",
        id: "prior-class-link",
        label: "C",
      },
      {
        type: "mapping",
        from: "page:new-a",
        to: "page:new-b",
        id: "new-mapping",
        label: "N",
      },
    ];
    const paths = relationshipPaths(layout, edges);
    const incident = paths.filter((path) => path.edge.from === hub.id);
    const obstacles = incident.flatMap((path) =>
      [0.5, 0.35].map((t) => {
        const [a, b] = path.points!;
        const x = a.x * (1 - t) + b.x * t,
          y = a.y * (1 - t) + b.y * t;
        return { minX: x - 12, maxX: x + 12, minY: y - 10, maxY: y + 10 };
      }),
    );
    const priorPaths = paths.filter((path) =>
      [
        "pages/prior-relationship",
        "prior-mapping",
        "prior-class-link",
      ].includes(directedEdgeId(path.edge)),
    );
    const previous = priorPaths.map((path) => ({
      id: directedEdgeId(path.edge),
      text: path.edge.relationship?.label ?? path.edge.label!,
      x: path.x,
      y: path.y,
      anchor: "middle" as const,
      baseline: "central" as const,
      box: {
        minX: path.x - 6,
        maxX: path.x + 6,
        minY: path.y - 8,
        maxY: path.y + 8,
      },
      curveT: 0.5,
    }));
    const view = { x: 0, y: 0, scale: 1 },
      viewport = { width: 13000, height: 13000 };
    const reservation = reservePriorityGraphLabels(
      layout,
      edges,
      paths,
      view,
      hub.id,
      viewport,
      obstacles,
      previous,
    );
    expect(reservation.used).toBeGreaterThanOrEqual(900);
    expect(reservation.used).toBeLessThanOrEqual(1000);
    const reservedRelation = reservation.previous.find(
      (label) => label.id === "pages/prior-relationship",
    )!;
    expect(reservation.obstacles).toContainEqual(reservedRelation.box);
    const nodeLayout = { ...layout, nodes: [labelNode] };
    const before = cullGraphLabels(
      nodeLayout,
      [],
      view,
      null,
      viewport,
      obstacles,
    );
    const after = cullGraphLabels(nodeLayout, [], view, null, viewport, [
      ...obstacles,
      ...reservation.obstacles,
    ]);
    expect(before).toHaveLength(1);
    expect(after).toHaveLength(1);
    expect(boxesIntersect(before[0].box, reservedRelation.box)).toBe(true);
    expect(boxesIntersect(after[0].box, reservedRelation.box)).toBe(false);
    const work = {
      candidates: reservation.used,
      start: reservation.used,
      reserved: reservation.reserved,
    };
    const labels = cullRelationshipLabels(
      paths,
      layout,
      view,
      after,
      viewport,
      obstacles,
      edges,
      work,
      previous,
      hub.id,
    );
    const ids = labels.map((label) => label.id);
    for (const id of [
      "pages/prior-relationship",
      "prior-mapping",
      "prior-class-link",
    ])
      expect(ids).toContain(id);
    expect(ids).not.toContain("new-mapping");
    expect(work.candidates).toBeLessThanOrEqual(2000);

    // Even with only one global candidate left, check the unrelated prior first.
    const nearlyExhausted = { candidates: 1999, start: 1999 };
    const mappingPaths = paths.filter(
      (path) =>
        path.edge.id === "prior-mapping" || path.edge.id === "new-mapping",
    );
    const last = cullRelationshipLabels(
      mappingPaths,
      layout,
      view,
      [],
      viewport,
      [],
      edges,
      nearlyExhausted,
      previous,
      hub.id,
    );
    expect(last.map((label) => label.id)).toEqual(["prior-mapping"]);
    expect(nearlyExhausted.candidates).toBe(2000);
  });

  it("reserves an unselected prior mapping before a new relationship", () => {
    const layout = layoutDomainGraph(typedGraph());
    const a = {
      ...layout.nodes.find((node) => node.id === "page:customer")!,
      x: 100,
      y: 250,
      r: 10,
    };
    const b = {
      ...layout.nodes.find((node) => node.id === "page:order")!,
      x: 900,
      y: 250,
      r: 10,
    };
    const c = { ...a, id: "page:c", y: 400 },
      d = { ...b, id: "page:d", y: 400 };
    layout.nodes = [a, b, c, d];
    const old = {
      edge: {
        type: "mapping" as const,
        from: a.id,
        to: b.id,
        id: "prior",
        label: "Prior",
      },
      d: "M 100 250 L 900 250",
      x: 500,
      y: 250,
      bounds: { minX: 100, maxX: 900, minY: 250, maxY: 250 },
    };
    const fresh = {
      edge: {
        type: "relationship" as const,
        from: c.id,
        to: d.id,
        relationship: { name: "pages/fresh", label: "Fresh" },
      },
      d: "M 100 400 Q 500 100 900 400",
      x: 500,
      y: 250,
      bounds: { minX: 100, maxX: 900, minY: 100, maxY: 400 },
    };
    const previous = [
      {
        id: "prior",
        text: "Prior",
        x: 500,
        y: 250,
        anchor: "middle" as const,
        baseline: "central" as const,
        box: { minX: 480, maxX: 520, minY: 242, maxY: 258 },
        curveT: 0.5,
      },
    ];
    const view = { x: 0, y: 0, scale: 1 },
      viewport = { width: 1000, height: 600 };
    const reservation = reservePriorityGraphLabels(
      layout,
      [],
      [fresh, old],
      view,
      null,
      viewport,
      [],
      previous,
    );
    expect(reservation.used).toBeGreaterThan(0);
    expect(reservation.previous[0].id).toBe("prior");
    expect(reservation.obstacles).toContainEqual(reservation.previous[0].box);
    const work = {
      start: reservation.used,
      candidates: reservation.used,
      reserved: reservation.reserved,
    };
    const labels = cullRelationshipLabels(
      [fresh, old],
      layout,
      view,
      [],
      viewport,
      [],
      [],
      work,
      previous,
    );
    expect(labels[0].id).toBe("prior");
    expect(work.candidates).toBeLessThanOrEqual(2000);
  });

  it("keeps node-label counts stable across an unselected 5/40/30 zoom round trip", () => {
    const template = layoutDomainGraph(typedGraph()).nodes.find(
      (node) => node.id === "page:customer",
    )!;
    const node = (
      id: string,
      name: string,
      type: GraphNodeType,
      pageType?: string,
    ) => ({
      ...template,
      id,
      ref: id,
      fullName: id,
      name,
      type,
      pageType,
      degree: 0,
      otherLinks: 0,
    });
    const domain = node("domain:demo", "Ontology demo", "domain");
    const classes = Array.from({ length: 5 }, (_, i) =>
      node(`page:class${i}`, `Class ${i}`, "page", "CLASS"),
    );
    const properties = Array.from({ length: 40 }, (_, i) =>
      node(`page:property${i}`, `Property ${i}`, "page", "PROPERTY"),
    );
    const tables = Array.from({ length: 30 }, (_, i) =>
      node(`table:t${i}`, `table_${i}`, "table"),
    );
    const graph: DomainGraph = {
      nodes: [domain, ...classes, ...properties, ...tables],
      edges: [
        ...classes.map((item, i) => ({
          type: "relationship" as const,
          from: item.id,
          to: classes[(i + 1) % classes.length].id,
          relationship: { name: `pages/r${i}`, label: `Relation ${i}` },
        })),
        ...properties.map((item, i) => ({
          type: "property" as const,
          from: item.id,
          to: classes[i % classes.length].id,
          id: `property:${i}`,
          label: "property of",
        })),
        ...tables.map((item, i) => ({
          type: "mapping" as const,
          from: classes[i % classes.length].id,
          to: item.id,
          id: `mapping:${i}`,
          label: "maps to",
        })),
      ],
    };
    for (const edge of graph.edges)
      for (const id of [edge.from, edge.to])
        graph.nodes.find((item) => item.id === id)!.degree++;
    const layout = layoutDomainGraph(graph),
      paths = relationshipPaths(layout, graph.edges);
    expect(
      graph.edges.filter((edge) => edge.type === "relationship"),
    ).toHaveLength(5);
    expect(graph.edges.filter((edge) => edge.type === "property")).toHaveLength(
      40,
    );
    expect(graph.edges.filter((edge) => edge.type === "mapping")).toHaveLength(
      30,
    );
    const viewport = { width: 1104, height: 692 };
    const obstacles = [
      {
        minX: 0,
        maxX: LEGEND_RESERVE.width,
        minY: viewport.height - LEGEND_RESERVE.height,
        maxY: viewport.height,
      },
      {
        minX: viewport.width - CONTROLS_RESERVE.width,
        maxX: viewport.width,
        minY: viewport.height - 144,
        maxY: viewport.height,
      },
    ];
    const fit = fitGraphView(layout, viewport),
      scale = fit.scale * 1.25;
    const zoom = {
      scale,
      x:
        viewport.width / 2 - ((viewport.width / 2 - fit.x) / fit.scale) * scale,
      y:
        viewport.height / 2 -
        ((viewport.height / 2 - fit.y) / fit.scale) * scale,
    };
    const frame = (
      view: typeof fit,
      previous: ReturnType<typeof cullRelationshipLabels>,
    ) => {
      const reservation = reservePriorityGraphLabels(
        layout,
        graph.edges,
        paths,
        view,
        null,
        viewport,
        obstacles,
        previous,
      );
      const nodeLabels = cullGraphLabels(
        layout,
        graph.edges,
        view,
        null,
        viewport,
        [...obstacles, ...reservation.obstacles],
      );
      const work = {
        candidates: reservation.used,
        start: reservation.used,
        reserved: reservation.reserved,
      };
      const edgeLabels = cullRelationshipLabels(
        paths,
        layout,
        view,
        nodeLabels,
        viewport,
        obstacles,
        graph.edges,
        work,
        previous,
      );
      expect(work.candidates).toBeLessThanOrEqual(2000);
      return { nodeLabels, edgeLabels, reservation };
    };
    const fresh = frame(fit, []),
      zoomed = frame(zoom, fresh.edgeLabels),
      returned = frame(fit, zoomed.edgeLabels);
    expect(fresh.nodeLabels.length).toBeGreaterThan(0);
    expect(
      zoomed.edgeLabels.some(
        (label) =>
          label.id.startsWith("property:") || label.id.startsWith("mapping:"),
      ),
    ).toBe(true);
    expect([
      fresh.reservation.used,
      zoomed.reservation.used,
      returned.reservation.used,
    ]).toEqual([0, 0, 0]);
    expect(returned.nodeLabels.length).toBe(fresh.nodeLabels.length);
    expect(returned.nodeLabels).toEqual(fresh.nodeLabels);
  });

  it("keeps crowded unselected graphs node-label-first", () => {
    const layout = layoutDomainGraph(typedGraph());
    const a = {
      ...layout.nodes.find((node) => node.id === "page:customer")!,
      x: 100,
      y: 100,
      r: 10,
    };
    const b = {
      ...layout.nodes.find((node) => node.id === "page:order")!,
      x: 900,
      y: 100,
      r: 10,
    };
    layout.nodes = [a, b];
    const paths = Array.from({ length: 9 }, (_, i) => ({
      edge: {
        type: "relationship" as const,
        from: a.id,
        to: b.id,
        relationship: { name: `pages/crowded${i}`, label: `R${i}` },
      },
      d: `M 100 ${100 + 30 * i} L 900 ${100 + 30 * i}`,
      x: 500,
      y: 100 + 30 * i,
      bounds: { minX: 100, maxX: 900, minY: 100 + 30 * i, maxY: 100 + 30 * i },
    }));
    const view = { x: 0, y: 0, scale: 1 },
      viewport = { width: 1000, height: 500 };
    const unselected = reservePriorityGraphLabels(
      layout,
      [],
      paths,
      view,
      null,
      viewport,
      [],
    );
    expect(unselected.used).toBe(0);
    expect(unselected.obstacles).toEqual([]);
    const selected = reservePriorityGraphLabels(
      layout,
      [],
      paths,
      view,
      a.id,
      viewport,
      [],
    );
    expect(selected.used).toBeGreaterThan(0);
    expect(selected.used).toBeLessThanOrEqual(1000);
  });

  it("finds a safe non-midpoint candidate on an unpaired relationship", () => {
    const layout = layoutDomainGraph(typedGraph());
    const a = {
      ...layout.nodes.find((node) => node.id === "page:customer")!,
      x: 100,
      y: 200,
      r: 15,
    };
    const b = {
      ...layout.nodes.find((node) => node.id === "page:order")!,
      x: 900,
      y: 200,
      r: 15,
    };
    layout.nodes = [a, b];
    const path = {
      edge: {
        type: "relationship" as const,
        from: a.id,
        to: b.id,
        relationship: { name: "pages/related", label: "Related party" },
      },
      d: "M 100 200 L 900 200",
      x: 500,
      y: 200,
      bounds: { minX: 100, maxX: 900, minY: 200, maxY: 200 },
    };
    const work = { candidates: 0 };
    const labels = cullRelationshipLabels(
      [path],
      layout,
      { x: 0, y: 0, scale: 1 },
      [],
      { width: 1000, height: 500 },
      [{ minX: 450, maxX: 550, minY: 190, maxY: 210 }],
      [],
      work,
    );
    expect(labels.map((label) => label.text)).toEqual(["Related party"]);
    expect(labels[0].x).not.toBe(500);
    expect(labels[0].curveT).not.toBe(0.5);
    expect(work.candidates).toBeGreaterThan(1);
    expect(work.candidates).toBeLessThanOrEqual(2000);
  });

  it("prioritizes selected incident relationships over previously visible unrelated ones", () => {
    const layout = layoutDomainGraph(typedGraph());
    const a = {
      ...layout.nodes.find((node) => node.id === "page:customer")!,
      x: 200,
      y: 200,
      r: 15,
    };
    const b = {
      ...layout.nodes.find((node) => node.id === "page:order")!,
      x: 800,
      y: 200,
      r: 15,
    };
    const c = { ...a, id: "page:other-a", x: 200, y: 400 };
    const d = { ...b, id: "page:other-b", x: 800, y: 400 };
    layout.nodes = [a, b, c, d];
    const incident = {
      edge: {
        type: "relationship" as const,
        from: a.id,
        to: b.id,
        relationship: { name: "pages/incident", label: "Incident" },
      },
      d: "M 200 200 Q 500 300 800 200",
      x: 500,
      y: 250,
      bounds: { minX: 200, maxX: 800, minY: 200, maxY: 300 },
    };
    const dimmed = {
      edge: {
        type: "mapping" as const,
        from: c.id,
        to: d.id,
        id: "pages/dimmed",
        label: "Dimmed",
      },
      d: "M 200 400 Q 500 100 800 400",
      x: 500,
      y: 250,
      bounds: { minX: 200, maxX: 800, minY: 100, maxY: 400 },
    };
    const previous = [
      {
        id: "pages/dimmed",
        text: "Dimmed",
        x: 500,
        y: 250,
        anchor: "middle" as const,
        baseline: "central" as const,
        box: { minX: 473, maxX: 527, minY: 242, maxY: 258 },
        curveT: 0.5,
      },
    ];
    const labels = cullRelationshipLabels(
      [dimmed, incident],
      layout,
      { x: 0, y: 0, scale: 1 },
      [],
      { width: 1104, height: 692 },
      [],
      [],
      undefined,
      previous,
      a.id,
    );
    expect(labels[0].id).toBe("pages/incident");
    expect(labels.map((label) => label.id)).toContain("pages/incident");
    expect(labels.map((label) => label.id)).not.toContain("pages/dimmed");

    const work = { candidates: 1000, start: 1000 };
    const reserved = cullRelationshipLabels(
      [dimmed, incident],
      layout,
      { x: 0, y: 0, scale: 1 },
      [],
      { width: 1104, height: 692 },
      [],
      [],
      work,
      [{ ...previous[0], id: "pages/incident", text: "Incident" }, ...previous],
      a.id,
    );
    expect(reserved.map((label) => label.id)).toEqual(["pages/incident"]);
    // The dimmed prior now gets its initial check and one fallback attempt.
    expect(work.candidates).toBe(1003);
  });

  it("does not let a previous label overlap an already retained leader", () => {
    const layout = layoutDomainGraph(typedGraph());
    const a = {
      ...layout.nodes.find((node) => node.id === "page:customer")!,
      x: 200,
      y: 200,
      r: 15,
    };
    const b = {
      ...layout.nodes.find((node) => node.id === "page:order")!,
      x: 800,
      y: 200,
      r: 15,
    };
    const c = { ...a, id: "page:c", y: 199.8, r: 0 };
    const d = { ...b, id: "page:d", y: 199.8, r: 0 };
    layout.nodes = [a, b, c, d];
    const first = {
      edge: {
        type: "relationship" as const,
        from: a.id,
        to: b.id,
        relationship: { name: "pages/first", label: "P" },
      },
      d: "M 200 200 L 800 200",
      x: 500,
      y: 200,
      bounds: { minX: 200, maxX: 800, minY: 200, maxY: 200 },
    };
    const second = {
      edge: {
        type: "relationship" as const,
        from: c.id,
        to: d.id,
        relationship: { name: "pages/second", label: "Q" },
      },
      d: "M 200 199.8 L 800 199.8",
      x: 500,
      y: 199.8,
      bounds: { minX: 200, maxX: 800, minY: 199.8, maxY: 199.8 },
    };
    const previous = [
      {
        id: "pages/first",
        text: "P",
        x: 500,
        y: 220,
        anchor: "middle" as const,
        baseline: "central" as const,
        box: { minX: 493.5, maxX: 506.5, minY: 212, maxY: 228 },
        curveT: 0.5,
      },
      {
        id: "pages/second",
        text: "Q",
        x: 500,
        y: 201,
        anchor: "middle" as const,
        baseline: "central" as const,
        box: { minX: 493.5, maxX: 506.5, minY: 193, maxY: 209 },
        curveT: 0.5,
      },
    ];
    const blockers = [
      { minX: 0, maxX: 493, minY: 0, maxY: 500 },
      { minX: 507, maxX: 1000, minY: 0, maxY: 500 },
      { minX: 493, maxX: 507, minY: 0, maxY: 193 },
    ];
    expect(blockers.some((box) => boxesIntersect(box, previous[1].box))).toBe(
      false,
    );
    const labels = cullRelationshipLabels(
      [first, second],
      layout,
      { x: 0, y: 0, scale: 1 },
      [],
      { width: 1000, height: 500 },
      blockers,
      [],
      undefined,
      previous,
    );
    expect(labels.map((label) => label.id)).toEqual(["pages/first"]);
    expect(labels[0].leader).toBeDefined();
  });

  it.each([
    ["1440 Customer docked plain", 1104, 816, 692, "Customer", false],
    ["1440 Order docked plain", 1104, 816, 692, "Order", false],
    ["1280 Customer docked plain", 944, 656, 512, "Customer", false],
    ["1280 Order docked plain", 944, 656, 512, "Order", false],
    ["1440 Customer undocked plain", 1104, 1104, 692, "Customer", false],
    ["1440 Order undocked plain", 1104, 1104, 692, "Order", false],
    ["1280 Customer undocked plain", 944, 944, 512, "Customer", false],
    ["1280 Order undocked plain", 944, 944, 512, "Order", false],
    ["1440 Customer long", 1104, 816, 692, "Customer", true],
    ["1440 Order long", 1104, 816, 692, "Order", true],
    ["1280 Customer long", 944, 656, 512, "Customer", true],
    ["1280 Order long", 944, 656, 512, "Order", true],
  ] as const)(
    "places selected relationships safely in the real-shaped graph: %s",
    (_case, wide, width, height, selectedName, includeLong) => {
      for (const reverseIds of includeLong ? [false] : [false, true]) {
        const graph = seededOntologyGraph(reverseIds, includeLong);
        expect(graph.nodes).toHaveLength(includeLong ? 15 : 14);
        expect(
          graph.edges.filter((edge) => edge.type === "property"),
        ).toHaveLength(includeLong ? 7 : 6);
        if (includeLong)
          expect(
            graph.nodes.find((node) =>
              node.name.startsWith("Long property name"),
            )?.name,
          ).toHaveLength(200);
        const layout = layoutDomainGraph(graph);
        const paths = relationshipPaths(layout, graph.edges);
        const customer = layout.nodes.find((node) => node.name === "Customer")!;
        const order = layout.nodes.find((node) => node.name === "Order")!;
        const selected = selectedName === "Customer" ? customer.id : order.id;
        const midX = (customer.x + order.x) / 2,
          midY = (customer.y + order.y) / 2;
        const obstacles = (w: number) => [
          {
            minX: 0,
            minY: height - LEGEND_RESERVE.height,
            maxX: LEGEND_RESERVE.width,
            maxY: height,
          },
          {
            minX: w - CONTROLS_RESERVE.width,
            minY: height - 144,
            maxX: w,
            maxY: height,
          },
        ];
        const initialViewport = { width: wide, height };
        const initialView = fitGraphView(layout, initialViewport);
        const initialNodeLabels = cullGraphLabels(
          layout,
          graph.edges,
          initialView,
          null,
          initialViewport,
          obstacles(wide),
        );
        let previous = cullRelationshipLabels(
          paths,
          layout,
          initialView,
          initialNodeLabels,
          initialViewport,
          obstacles(wide),
          graph.edges,
        );
        const viewport = { width, height };
        const fit = fitGraphView(layout, viewport);
        if (!includeLong) {
          const first = reservePriorityGraphLabels(
            layout,
            graph.edges,
            paths,
            fit,
            selected,
            viewport,
            obstacles(width),
          );
          const firstNodes = cullGraphLabels(
            layout,
            graph.edges,
            fit,
            selected,
            viewport,
            [...obstacles(width), ...first.obstacles],
          );
          const firstWork = {
            candidates: first.used,
            start: first.used,
            reserved: first.reserved,
          };
          const fresh = cullRelationshipLabels(
            paths,
            layout,
            fit,
            firstNodes,
            viewport,
            obstacles(width),
            graph.edges,
            firstWork,
            [],
            selected,
          );
          for (const name of [
            "Places",
            "Placed by",
            ...(!reverseIds ? ["Related party"] : []),
          ])
            expect(
              fresh.map((label) => label.text),
              `${_case}, fresh selected fit`,
            ).toContain(name);
          expect(firstWork.candidates).toBeLessThanOrEqual(2000);
        }
        for (const scale of [fit.scale, 1, 1.5, 2, 2.5, 3]) {
          const view =
            scale === fit.scale
              ? fit
              : {
                  scale,
                  x: width / 2 - midX * scale,
                  y: height / 2 - midY * scale,
                };
          const reservation = reservePriorityGraphLabels(
            layout,
            graph.edges,
            paths,
            view,
            selected,
            viewport,
            obstacles(width),
            previous,
          );
          const nodes = cullGraphLabels(
            layout,
            graph.edges,
            view,
            selected,
            viewport,
            [...obstacles(width), ...reservation.obstacles],
          );
          if (width === 656)
            expect(
              nodes.some(
                (label) => label.id === selected && label.text === selectedName,
              ),
              `${_case}, zoom=${scale}`,
            ).toBe(true);
          const work = {
            candidates: reservation.used,
            start: reservation.used,
            reserved: reservation.reserved,
          };
          const labels = cullRelationshipLabels(
            paths,
            layout,
            view,
            nodes,
            viewport,
            obstacles(width),
            graph.edges,
            work,
            previous,
            selected,
          );
          const names = labels.map((label) => label.text);
          // Dense QA data can cull “Placed by” and “Related party”; reverse IDs can also cull “Related party” despite stable selected labels.
          if (!includeLong || (width === 816 && scale === fit.scale)) {
            expect(
              names.filter((name) => name === "Places"),
              `${_case}, zoom=${scale}`,
            ).toHaveLength(1);
            expect(
              names.filter((name) => name === "Placed by"),
              `${_case}, zoom=${scale}`,
            ).toHaveLength(1);
          }
          if ((!includeLong && !reverseIds) || (includeLong && scale >= 2.5))
            expect(
              names.filter((name) => name === "Related party"),
              `${_case}, zoom=${scale}`,
            ).toHaveLength(1);
          if (includeLong && scale >= 1.5) {
            expect(names.filter((name) => name === "Places")).toHaveLength(1);
            expect(names.filter((name) => name === "Placed by")).toHaveLength(
              1,
            );
          }
          expect(work.candidates).toBeLessThanOrEqual(2000);
          for (const label of labels) {
            expect(label.box.minX).toBeGreaterThanOrEqual(0);
            expect(label.box.maxX).toBeLessThanOrEqual(width);
            expect(label.box.minY).toBeGreaterThanOrEqual(0);
            expect(label.box.maxY).toBeLessThanOrEqual(height);
            for (const other of [
              ...nodes,
              ...labels.filter((item) => item !== label),
            ])
              expect(boxesIntersect(label.box, other.box)).toBe(false);
            for (const overlay of obstacles(width))
              expect(boxesIntersect(label.box, overlay)).toBe(false);
            if (label.leader)
              expect(
                Math.hypot(
                  label.leader.endX - label.leader.x,
                  label.leader.endY - label.leader.y,
                ) * scale,
              ).toBeLessThanOrEqual(20);
            for (const node of layout.nodes) {
              const x = node.x * scale + view.x,
                y = node.y * scale + view.y;
              const dx = Math.max(label.box.minX - x, 0, x - label.box.maxX),
                dy = Math.max(label.box.minY - y, 0, y - label.box.maxY);
              expect(Math.hypot(dx, dy)).toBeGreaterThanOrEqual(node.r * scale);
            }
            const own = paths.find(
              (path) =>
                isDirectedEdge(path.edge) &&
                directedEdgeId(path.edge) === label.id,
            )!;
            expect(own).toBeDefined();
            const ownDistance =
              distanceToCurve(own.d, label.x, label.y) * scale;
            expect(ownDistance).toBeLessThanOrEqual(20.1);
            for (const other of paths.filter((path) => path !== own))
              expect(ownDistance).toBeLessThanOrEqual(
                distanceToCurve(other.d, label.x, label.y) * scale + 0.1,
              );
          }
          previous = labels;
        }
      }
    },
  );

  it("reserves conservative glyph widths for compact and wide edge labels", () => {
    const layout = { ...layoutDomainGraph(typedGraph()), nodes: [] };
    for (const [text, expectedWidth] of [
      ["Placed by", 70],
      ["WWW", 38],
      ["mmm", 38],
      ["###", 38],
      ["0123456789", 82],
      ["iiiiii", 32],
      ["界界", 26],
    ] as const) {
      const edge = {
        type: "relationship" as const,
        from: "a",
        to: "b",
        relationship: { name: `pages/${text}`, label: text },
      };
      const path = {
        edge,
        d: "",
        x: 500,
        y: 250,
        bounds: { minX: 0, maxX: 1000, minY: 0, maxY: 500 },
      };
      const labels = cullRelationshipLabels(
        [path],
        layout,
        { x: 0, y: 0, scale: 1 },
        [],
        { width: 1000, height: 500 },
        [],
      );
      expect(labels).toHaveLength(1);
      expect(labels[0].box.maxX - labels[0].box.minX).toBe(expectedWidth);
    }
  });

  it.each([
    ["1440 undocked", 1104, 692, false, false],
    ["1440 docked", 816, 692, true, false],
    ["1280 undocked", 944, 512, false, false],
    ["1280 docked", 656, 512, true, false],
    ["1440 docked, unselected", 816, 692, false, false],
    ["1280 docked, unselected", 656, 512, false, false],
    ["1440 undocked, reverse identities", 1104, 692, false, true],
    ["1440 docked, reverse identities", 816, 692, true, true],
    ["1280 undocked, reverse identities", 944, 512, false, true],
    ["1280 docked, reverse identities", 656, 512, true, true],
  ] as const)(
    "draws both seeded antiparallel labels at fit and zoom: %s",
    (_name, width, height, selected, reverseIds) => {
      const graph = seededOntologyGraph(reverseIds);
      expect(graph.nodes).toHaveLength(14);
      expect(
        graph.edges.filter((edge) => edge.type === "relationship"),
      ).toHaveLength(3);
      expect(
        graph.edges.filter((edge) => edge.type === "property"),
      ).toHaveLength(6);
      expect(
        graph.edges.filter((edge) => edge.type === "mapping"),
      ).toHaveLength(3);
      expect(
        graph.edges.filter((edge) => edge.type === "class-link"),
      ).toHaveLength(1);
      expect(
        graph.edges.filter((edge) => edge.type === "membership"),
      ).toHaveLength(0);
      const layout = layoutDomainGraph(graph);
      const paths = relationshipPaths(layout, graph.edges);
      const customer = layout.nodes.find((node) => node.name === "Customer")!;
      const order = layout.nodes.find((node) => node.name === "Order")!;
      const selectedId = selected ? customer.id : null;
      const viewport = { width, height };
      const obstacles = [
        {
          minX: 0,
          minY: height - LEGEND_RESERVE.height,
          maxX: LEGEND_RESERVE.width,
          maxY: height,
        },
        {
          minX: width - CONTROLS_RESERVE.width,
          minY: height - 144,
          maxX: width,
          maxY: height,
        },
      ];
      const fit = fitGraphView(layout, viewport);
      const midX = (customer.x + order.x) / 2,
        midY = (customer.y + order.y) / 2;
      let previous: ReturnType<typeof cullRelationshipLabels> = [];
      for (const scale of [fit.scale, 1, 1.5, 2, 2.5, 3]) {
        const view =
          scale === fit.scale
            ? fit
            : {
                scale,
                x: width / 2 - midX * scale,
                y: height / 2 - midY * scale,
              };
        const reservation = !selected
          ? reservePriorityGraphLabels(
              layout,
              graph.edges,
              paths,
              view,
              null,
              viewport,
              obstacles,
              previous,
            )
          : { obstacles: [], used: 0, previous, reserved: [] };
        const nodes = cullGraphLabels(
          layout,
          graph.edges,
          view,
          selectedId,
          viewport,
          [...obstacles, ...reservation.obstacles],
        );
        const work = {
          candidates: reservation.used,
          start: reservation.used,
          reserved: reservation.reserved,
        };
        const labels = cullRelationshipLabels(
          paths,
          layout,
          view,
          nodes,
          viewport,
          obstacles,
          graph.edges,
          work,
          previous,
        );
        const names = labels.map((label) => label.text);
        if (!selected && (!reverseIds || scale === fit.scale))
          expect(
            names.filter((name) => name === "Related party"),
            `viewport ${width}x${height}, zoom=${scale}`,
          ).toHaveLength(1);
        expect(
          names,
          `viewport ${width}x${height}, selected=${selected}, zoom=${scale}`,
        ).toContain("Places");
        expect(
          names,
          `viewport ${width}x${height}, selected=${selected}, zoom=${scale}`,
        ).toContain("Placed by");
        expect(names.filter((name) => name === "Places")).toHaveLength(1);
        expect(names.filter((name) => name === "Placed by")).toHaveLength(1);
        expect(work.candidates).toBeLessThanOrEqual(2000);
        for (const label of labels.filter(
          (item) =>
            item.text === "Places" ||
            item.text === "Placed by" ||
            (!selected && !reverseIds && item.text === "Related party"),
        )) {
          expect(label.box.minX).toBeGreaterThanOrEqual(0);
          expect(label.box.maxX).toBeLessThanOrEqual(width);
          expect(label.box.minY).toBeGreaterThanOrEqual(0);
          expect(label.box.maxY).toBeLessThanOrEqual(height);
          for (const other of [
            ...nodes,
            ...labels.filter((item) => item !== label),
          ])
            expect(boxesIntersect(label.box, other.box)).toBe(false);
          for (const node of layout.nodes) {
            const x = node.x * scale + view.x,
              y = node.y * scale + view.y;
            const dx = Math.max(label.box.minX - x, 0, x - label.box.maxX);
            const dy = Math.max(label.box.minY - y, 0, y - label.box.maxY);
            expect(Math.hypot(dx, dy)).toBeGreaterThanOrEqual(node.r * scale);
          }
          if (label.leader) {
            const length =
              Math.hypot(
                label.leader.endX - label.leader.x,
                label.leader.endY - label.leader.y,
              ) * scale;
            expect(length).toBeLessThanOrEqual(20);
          }
          const own = paths.find(
            (path) => path.edge.relationship?.name === label.id,
          )!;
          const ownDistance = distanceToCurve(own.d, label.x, label.y) * scale;
          expect(ownDistance).toBeLessThanOrEqual(20.1);
          for (const other of paths.filter((path) => path !== own))
            expect(ownDistance).toBeLessThanOrEqual(
              distanceToCurve(other.d, label.x, label.y) * scale + 0.1,
            );
        }
        previous = labels;
      }
    },
  );

  it("places previously visible labels before new competing labels", () => {
    const layout = layoutDomainGraph(typedGraph());
    const a = {
      ...layout.nodes.find((node) => node.id === "page:customer")!,
      x: 200,
      y: 200,
      r: 15,
    };
    const b = {
      ...layout.nodes.find((node) => node.id === "page:order")!,
      x: 800,
      y: 200,
      r: 15,
    };
    layout.nodes = [a, b];
    const make = (id: string) => ({
      edge: {
        type: "relationship" as const,
        from: a.id,
        to: b.id,
        relationship: { name: `pages/${id}`, label: id },
      },
      d: "M 200 200 Q 500 300 800 200",
      x: 500,
      y: 250,
      bounds: { minX: 200, maxX: 800, minY: 200, maxY: 300 },
    });
    const old = make("old"),
      fresh = make("new");
    const previous = {
      id: "pages/old",
      text: "old",
      x: 500,
      y: 250,
      anchor: "middle" as const,
      baseline: "central" as const,
      box: { minX: 481, maxX: 519, minY: 242, maxY: 258 },
      curveT: 0.5,
    };
    const labels = cullRelationshipLabels(
      [fresh, old],
      layout,
      { x: 0, y: 0, scale: 1 },
      [],
      { width: 1104, height: 692 },
      [],
      [],
      undefined,
      [previous],
    );
    expect(labels[0].id).toBe("pages/old");
    expect(labels[0].x).toBeCloseTo(previous.x);
    expect(labels[0].y).toBeCloseTo(previous.y);
  });

  it("tries all previous placements before searching alternatives", () => {
    const layout = layoutDomainGraph(typedGraph());
    const a = {
      ...layout.nodes.find((node) => node.id === "page:customer")!,
      x: 200,
      y: 200,
      r: 15,
    };
    const b = {
      ...layout.nodes.find((node) => node.id === "page:order")!,
      x: 800,
      y: 200,
      r: 15,
    };
    layout.nodes = [a, b];
    const make = (id: string) => ({
      edge: {
        type: "relationship" as const,
        from: a.id,
        to: b.id,
        relationship: { name: `pages/${id}`, label: id },
      },
      d: "M 200 200 Q 500 300 800 200",
      x: 500,
      y: 250,
      bounds: { minX: 200, maxX: 800, minY: 200, maxY: 300 },
    });
    const oldA = make("old-a"),
      oldB = make("old-b");
    const previous = [
      {
        id: "pages/old-a",
        text: "old-a",
        x: -1000,
        y: -1000,
        anchor: "middle" as const,
        baseline: "central" as const,
        box: { minX: -1031, maxX: -969, minY: -1008, maxY: -992 },
        curveT: 0.5,
      },
      {
        id: "pages/old-b",
        text: "old-b",
        x: 500,
        y: 250,
        anchor: "middle" as const,
        baseline: "central" as const,
        box: { minX: 469, maxX: 531, minY: 242, maxY: 258 },
        curveT: 0.5,
      },
    ];
    const labels = cullRelationshipLabels(
      [oldA, oldB],
      layout,
      { x: 0, y: 0, scale: 1 },
      [],
      { width: 1104, height: 692 },
      [],
      [],
      undefined,
      previous,
    );
    expect(labels[0].id).toBe("pages/old-b");
    expect(labels[0].x).toBeCloseTo(500);
    expect(labels[0].y).toBeCloseTo(250);
  });

  it("retains a valid si22-style previous placement in one candidate", () => {
    const layout = layoutDomainGraph(typedGraph());
    const a = {
      ...layout.nodes.find((node) => node.id === "page:customer")!,
      x: 200,
      y: 200,
      r: 15,
    };
    const b = {
      ...layout.nodes.find((node) => node.id === "page:order")!,
      x: 800,
      y: 200,
      r: 15,
    };
    layout.nodes = [a, b];
    const path = {
      edge: {
        type: "relationship" as const,
        from: a.id,
        to: b.id,
        relationship: { name: "pages/si22", label: "Skipped by 22" },
      },
      d: "M 200 200 Q 500 300 800 200",
      x: 500,
      y: 250,
      bounds: { minX: 200, maxX: 800, minY: 200, maxY: 300 },
    };
    const previous = {
      id: "pages/si22",
      text: "Skipped by 22",
      x: 380,
      y: 242,
      anchor: "middle" as const,
      baseline: "central" as const,
      box: { minX: 301, maxX: 459, minY: 234, maxY: 250 },
      curveT: 0.3,
    };
    const work = { candidates: 0 };
    const labels = cullRelationshipLabels(
      [path],
      layout,
      { x: -20, y: -10, scale: 1.1 },
      [],
      { width: 1104, height: 692 },
      [],
      [],
      work,
      [previous],
    );
    expect(labels).toHaveLength(1);
    expect(labels[0].id).toBe("pages/si22");
    expect(labels[0].x).toBeCloseTo(previous.x);
    expect(labels[0].y).toBeCloseTo(previous.y);
    expect(work.candidates).toBe(1);
  });

  it("reserves half the budget for prior labels without starving a new label", () => {
    const layout = layoutDomainGraph(typedGraph());
    const a = {
      ...layout.nodes.find((node) => node.id === "page:customer")!,
      x: 200,
      y: 100,
      r: 10,
    };
    const b = {
      ...layout.nodes.find((node) => node.id === "page:order")!,
      x: 800,
      y: 100,
      r: 10,
    };
    const c = { ...a, id: "page:c", x: 200, y: 500 };
    const d = { ...b, id: "page:d", x: 800, y: 500 };
    layout.nodes = [a, b, c, d];
    const old = Array.from({ length: 1200 }, (_, i) => ({
      edge: {
        type: "relationship" as const,
        from: a.id,
        to: b.id,
        relationship: { name: `pages/old${i}`, label: "Old" },
      },
      d: "M 200 100 Q 500 200 800 100",
      x: 500,
      y: 150,
      bounds: { minX: 200, maxX: 800, minY: 100, maxY: 200 },
    }));
    const fresh = {
      edge: {
        type: "relationship" as const,
        from: c.id,
        to: d.id,
        relationship: { name: "pages/fresh", label: "Fresh" },
      },
      d: "M 200 500 L 800 500",
      x: 500,
      y: 500,
      bounds: { minX: 200, maxX: 800, minY: 500, maxY: 500 },
    };
    const previous = old.map((path) => ({
      id: path.edge.relationship.name,
      text: "Old",
      x: -1000,
      y: -1000,
      anchor: "middle" as const,
      baseline: "central" as const,
      box: { minX: -1020, maxX: -980, minY: -1008, maxY: -992 },
      curveT: 0.5,
    }));
    const work = { candidates: 0 };
    const labels = cullRelationshipLabels(
      [fresh, ...old],
      layout,
      { x: 0, y: 0, scale: 1 },
      [],
      { width: 1000, height: 692 },
      [{ minX: 0, maxX: 1000, minY: 70, maxY: 250 }],
      [],
      work,
      previous,
    );
    expect(labels.map((label) => label.text)).toEqual(["Fresh"]);
    expect(work.candidates).toBe(1001);
  });

  it("rejects an invalid prior placement before trying the normal candidate", () => {
    const layout = layoutDomainGraph(typedGraph());
    const a = {
      ...layout.nodes.find((node) => node.id === "page:customer")!,
      x: 200,
      y: 200,
      r: 15,
    };
    const b = {
      ...layout.nodes.find((node) => node.id === "page:order")!,
      x: 800,
      y: 200,
      r: 15,
    };
    layout.nodes = [a, b];
    const path = {
      edge: {
        type: "relationship" as const,
        from: a.id,
        to: b.id,
        relationship: { name: "pages/si22", label: "Skipped by 22" },
      },
      d: "M 200 200 Q 500 300 800 200",
      x: 500,
      y: 250,
      bounds: { minX: 200, maxX: 800, minY: 200, maxY: 300 },
    };
    const previous = {
      id: "pages/si22",
      text: "Skipped by 22",
      x: 380,
      y: 300,
      anchor: "middle" as const,
      baseline: "central" as const,
      box: { minX: 301, maxX: 459, minY: 292, maxY: 308 },
      curveT: 0.3,
    };
    const work = { candidates: 0 };
    const labels = cullRelationshipLabels(
      [path],
      layout,
      { x: 0, y: 0, scale: 1 },
      [],
      { width: 1104, height: 692 },
      [],
      [],
      work,
      [previous],
    );
    expect(labels).toHaveLength(1);
    expect(labels[0].x).toBeCloseTo(500);
    expect(labels[0].y).toBeCloseTo(250);
    expect(work.candidates).toBe(2);

    const onCurve = { ...previous, y: 242 };
    const blocker = { ...a, id: "blocker", x: 380, y: 242, r: 10 };
    layout.nodes.push(blocker);
    const blockedByNode = cullRelationshipLabels(
      [path],
      layout,
      { x: 0, y: 0, scale: 1 },
      [],
      { width: 1104, height: 692 },
      [],
      [],
      work,
      [onCurve],
    );
    expect(blockedByNode[0].x).toBeCloseTo(500);
    expect(work.candidates).toBe(2);
    layout.nodes.pop();
    const blockedByLabel = cullRelationshipLabels(
      [path],
      layout,
      { x: 0, y: 0, scale: 1 },
      [],
      { width: 1104, height: 692 },
      [{ minX: 330, maxX: 335, minY: 235, maxY: 249 }],
      [],
      work,
      [onCurve],
    );
    expect(blockedByLabel[0].x).toBeCloseTo(500);
    expect(work.candidates).toBe(2);
    const offscreen = cullRelationshipLabels(
      [path],
      layout,
      { x: 0, y: 0, scale: 1 },
      [],
      { width: 1104, height: 692 },
      [],
      [],
      work,
      [{ ...onCurve, x: -1000 }],
    );
    expect(offscreen[0].x).toBeCloseTo(500);
    expect(work.candidates).toBe(2);
    const withoutParameter = cullRelationshipLabels(
      [path],
      layout,
      { x: 0, y: 0, scale: 1 },
      [],
      { width: 1104, height: 692 },
      [],
      [],
      work,
      [{ ...onCurve, curveT: undefined }],
    );
    expect(withoutParameter[0].x).toBeCloseTo(380);
    expect(work.candidates).toBe(1);
    const leaderBlocker = { ...a, id: "leader-blocker", x: 380, y: 246, r: 3 };
    layout.nodes.push(leaderBlocker);
    const blockedLeader = cullRelationshipLabels(
      [path],
      layout,
      { x: 0, y: 0, scale: 1 },
      [],
      { width: 1104, height: 692 },
      [],
      [],
      work,
      [{ ...onCurve, y: 258 }],
    );
    expect(blockedLeader[0].x).toBeCloseTo(500);
    expect(work.candidates).toBe(2);
    layout.nodes.pop();

    const untypedA = {
      ...a,
      id: "domain:near",
      type: "domain" as const,
      x: 200,
      y: 249,
      r: 0,
    };
    const untypedB = {
      ...b,
      id: "table:near",
      type: "table" as const,
      x: 800,
      y: 249,
      r: 0,
    };
    layout.nodes.push(untypedA, untypedB);
    const untypedEdge = {
      type: "membership" as const,
      from: untypedA.id,
      to: untypedB.id,
    };
    const nearerUntypedEdge = cullRelationshipLabels(
      [path],
      layout,
      { x: 0, y: 0, scale: 1 },
      [],
      { width: 1104, height: 692 },
      [],
      [path.edge, untypedEdge],
      work,
      [{ ...onCurve, y: 250 }],
    );
    expect(nearerUntypedEdge[0].x).toBeCloseTo(500);
    expect(work.candidates).toBe(2);
  });

  it("skips corridors fully covered by labels or nodes and counts a lone edge", () => {
    const { layout, paths, edges } = ontologyLabelFixture();
    const view = { x: 0, y: 0, scale: 1 };
    const viewport = { width: 1104, height: 692 };
    const work = { candidates: 17 };
    expect(
      cullRelationshipLabels([], layout, view, [], viewport, [], edges, work),
    ).toEqual([]);
    expect(work.candidates).toBe(0);
    const covered = [{ minX: 0, maxX: 1104, minY: 0, maxY: 692 }];
    expect(
      cullRelationshipLabels(
        paths,
        layout,
        view,
        [],
        viewport,
        covered,
        edges,
        work,
      ),
    ).toEqual([]);
    expect(work.candidates).toBe(0);
    layout.nodes.push({
      ...layout.nodes[0],
      id: "cover",
      x: 695,
      y: 328,
      r: 1000,
    });
    expect(
      cullRelationshipLabels(
        paths,
        layout,
        view,
        [],
        viewport,
        [],
        edges,
        work,
      ),
    ).toEqual([]);
    expect(work.candidates).toBe(0);
    layout.nodes.pop();
    cullRelationshipLabels(
      [paths[0]],
      layout,
      view,
      [],
      viewport,
      [],
      edges,
      work,
    );
    expect(work.candidates).toBe(1);
  });

  it("finds a clear on-curve label candidate between the initial sample positions", () => {
    const layout = layoutDomainGraph(typedGraph());
    const a = {
      ...layout.nodes.find((node) => node.id === "page:customer")!,
      x: 100,
      y: 200,
      r: 15,
    };
    const b = {
      ...layout.nodes.find((node) => node.id === "page:order")!,
      x: 900,
      y: 200,
      r: 15,
    };
    layout.nodes = [a, b];
    const bounds = { minX: 100, maxX: 900, minY: 200, maxY: 400 };
    const paths = [
      {
        edge: {
          type: "relationship" as const,
          from: a.id,
          to: b.id,
          relationship: { name: "pages/a", label: "P" },
        },
        d: "M 100 200 L 900 200",
        x: 500,
        y: 200,
        bounds,
      },
      {
        edge: {
          type: "relationship" as const,
          from: b.id,
          to: a.id,
          relationship: { name: "pages/b", label: "Other" },
        },
        d: "M 900 200 Q 500 400 100 200",
        x: 500,
        y: 300,
        bounds,
      },
    ];
    const obstacles = [
      { minX: 0, maxX: 512, minY: 150, maxY: 250 },
      { minX: 528, maxX: 1000, minY: 150, maxY: 250 },
    ];
    const labels = cullRelationshipLabels(
      paths,
      layout,
      { x: 0, y: 0, scale: 1 },
      [],
      { width: 1000, height: 500 },
      obstacles,
    );
    expect(labels.map((label) => label.text)).toContain("P");
    const narrow = [
      // P now reserves 12 px; keep the same 0.2 px feasible interval.
      { minX: 0, maxX: 514.26, minY: 150, maxY: 250 },
      { minX: 526.46, maxX: 1000, minY: 150, maxY: 250 },
    ];
    const narrowLabels = cullRelationshipLabels(
      paths,
      layout,
      { x: 0, y: 0, scale: 1 },
      [],
      { width: 1000, height: 500 },
      narrow,
    );
    expect(narrowLabels.map((label) => label.text)).toContain("P");
    const narrowP = narrowLabels.find((label) => label.text === "P")!;
    expect(narrowP.x).toBeGreaterThanOrEqual(520.26);
    expect(narrowP.x).toBeLessThanOrEqual(520.46);
    const narrowOffset = [
      { minX: 0, maxX: 1000, minY: 0, maxY: 193.9 },
      { minX: 0, maxX: 1000, minY: 210.1, maxY: 500 },
    ];
    const offsetLabels = cullRelationshipLabels(
      paths,
      layout,
      { x: 0, y: 0, scale: 1 },
      [],
      { width: 1000, height: 500 },
      narrowOffset,
    );
    expect(offsetLabels.map((label) => label.text)).toContain("P");
    const combined = cullRelationshipLabels(
      paths,
      layout,
      { x: 0, y: 0, scale: 1 },
      [],
      { width: 1000, height: 500 },
      [...narrow, ...narrowOffset],
    );
    expect(combined.map((label) => label.text)).toContain("P");
    const untypedA = {
      ...a,
      id: "domain:near",
      type: "domain" as const,
      x: 100,
      y: 205,
      r: 0,
    };
    const untypedB = {
      ...b,
      id: "table:near",
      type: "table" as const,
      x: 900,
      y: 205,
      r: 0,
    };
    layout.nodes.push(untypedA, untypedB);
    const untypedEdge = {
      type: "membership" as const,
      from: untypedA.id,
      to: untypedB.id,
    };
    const nearest = cullRelationshipLabels(
      paths,
      layout,
      { x: 0, y: 0, scale: 1 },
      [],
      { width: 1000, height: 500 },
      narrowOffset,
      [...paths.map((path) => path.edge), untypedEdge],
    );
    const p = nearest.find((label) => label.text === "P")!;
    expect(p).toBeDefined();
    expect(Math.abs(p.y - 200)).toBeLessThanOrEqual(Math.abs(p.y - 205));
    untypedA.y = 202.5;
    untypedB.y = 202.5;
    const ambiguous = cullRelationshipLabels(
      paths,
      layout,
      { x: 0, y: 0, scale: 1 },
      [],
      { width: 1000, height: 500 },
      narrowOffset,
      [...paths.map((path) => path.edge), untypedEdge],
    );
    expect(ambiguous.map((label) => label.text)).not.toContain("P");
  });

  it("never routes a displaced label leader through another label or node", () => {
    const {
      layout,
      paths,
      customer: a,
      table: blocker,
    } = ontologyLabelFixture();
    layout.nodes = layout.nodes.filter((node) => node.type !== "domain");
    const mapping = {
      edge: {
        type: "mapping" as const,
        from: a.id,
        to: blocker.id,
        id: "mapping",
        label: "maps to",
      },
      x: 630,
      y: 335,
      d: "",
      bounds: { minX: 0, maxX: 1104, minY: 0, maxY: 692 },
    };
    const obstacle = {
      id: "obstacle",
      text: "Other",
      x: 590,
      y: 326,
      anchor: "middle" as const,
      baseline: "central" as const,
      box: { minX: 535, maxX: 645, minY: 318, maxY: 334 },
    };
    const labels = cullRelationshipLabels(
      [mapping, ...paths],
      layout,
      { x: 0, y: 0, scale: 1 },
      [obstacle],
      { width: 1104, height: 692 },
      [
        { minX: 625, maxX: 631, minY: 336, maxY: 351 },
        { minX: 640, maxX: 650, minY: 300, maxY: 317 },
        { minX: 654, maxX: 664, minY: 350, maxY: 370 },
      ],
    );
    const places = labels.find((label) => label.text === "Places")!;
    expect(places).toBeDefined();
    expect(places.leader).toBeDefined();
    const leader = places.leader!;
    const endX = leader.endX;
    const endY = leader.endY;
    for (let i = 0; i < 100; i++) {
      const t = i / 100;
      const x = leader.x + t * (endX - leader.x);
      const y = leader.y + t * (endY - leader.y);
      expect(
        x > obstacle.box.minX &&
          x < obstacle.box.maxX &&
          y > obstacle.box.minY &&
          y < obstacle.box.maxY,
      ).toBe(false);
      expect(Math.hypot(x - blocker.x, y - blocker.y)).toBeGreaterThanOrEqual(
        blocker.r,
      );
    }
    const work = { candidates: 0 };
    const previousPath = paths.find(
      (path) => path.edge.relationship?.name === places.id,
    )!;
    const retained = cullRelationshipLabels(
      [previousPath],
      layout,
      { x: 0, y: 0, scale: 1 },
      [obstacle],
      { width: 1104, height: 692 },
      [
        { minX: 625, maxX: 631, minY: 336, maxY: 351 },
        { minX: 640, maxX: 650, minY: 300, maxY: 317 },
        { minX: 654, maxX: 664, minY: 350, maxY: 370 },
      ],
      [],
      work,
      [places],
    );
    expect(retained).toHaveLength(1);
    expect(retained[0].x).toBeCloseTo(places.x);
    expect(retained[0].y).toBeCloseTo(places.y);
    expect(retained[0].leader).toBeDefined();
    expect(work.candidates).toBe(1);
    const reservation = reservePriorityGraphLabels(
      layout,
      [],
      [previousPath],
      { x: 0, y: 0, scale: 1 },
      a.id,
      { width: 1104, height: 692 },
      [
        obstacle.box,
        { minX: 625, maxX: 631, minY: 336, maxY: 351 },
        { minX: 640, maxX: 650, minY: 300, maxY: 317 },
        { minX: 654, maxX: 664, minY: 350, maxY: 370 },
      ],
      [places],
    );
    expect(reservation.previous[0].leader).toBeDefined();
    expect(reservation.obstacles).toContainEqual(places.box);
    expect(reservation.obstacles).toContainEqual({
      minX: Math.min(leader.x, leader.endX) - 1,
      minY: Math.min(leader.y, leader.endY) - 1,
      maxX: Math.max(leader.x, leader.endX) + 1,
      maxY: Math.max(leader.y, leader.endY) + 1,
    });
  });

  it("keeps the ontology labels nearer their own curve than any other edge", () => {
    const { layout, paths, edges, table } = ontologyLabelFixture();
    const view = { x: 0, y: 0, scale: 1 };
    const nodeLabels = [
      {
        id: table.id,
        text: "customers",
        x: 590,
        y: 326,
        anchor: "middle" as const,
        baseline: "central" as const,
        box: { minX: 535, maxX: 645, minY: 318, maxY: 334 },
      },
    ];
    const labels = cullRelationshipLabels(
      paths,
      layout,
      view,
      nodeLabels,
      { width: 1104, height: 692 },
      [],
      edges,
    );
    expect(labels.map((label) => label.text).sort()).toEqual([
      "Placed by",
      "Places",
    ]);
    for (const label of labels) {
      const own = paths.find(
        (path) => path.edge.relationship?.name === label.id,
      )!;
      const other = paths.find((path) => path !== own)!;
      const ownDistance = distanceToCurve(own.d, label.x, label.y);
      expect(ownDistance).toBeLessThanOrEqual(20);
      expect(ownDistance).toBeLessThanOrEqual(
        distanceToCurve(other.d, label.x, label.y),
      );
      const membership = `M 535 346 L 590 286`;
      expect(ownDistance).toBeLessThanOrEqual(
        distanceToCurve(membership, label.x, label.y),
      );
    }
  });

  it("retains the ontology labels through centred zoom and culls them once offscreen", () => {
    const { layout, paths, edges, table, customer, order } =
      ontologyLabelFixture();
    const viewport = { width: 1104, height: 692 };
    const midX = (customer.x + order.x) / 2;
    const midY = (customer.y + order.y) / 2;
    let previous: ReturnType<typeof cullRelationshipLabels> = [];
    for (const scale of [1, 1.5, 2, 2.5, 3]) {
      const view = { scale, x: 552 - midX * scale, y: 346 - midY * scale };
      const tableX = table.x * scale + view.x;
      const tableY = table.y * scale + view.y + 40;
      const nodeLabels = [
        {
          id: table.id,
          text: "customers",
          x: table.x,
          y: table.y,
          anchor: "middle" as const,
          baseline: "central" as const,
          box: {
            minX: tableX - 55,
            maxX: tableX + 55,
            minY: tableY - 8,
            maxY: tableY + 8,
          },
        },
      ];
      const labels = cullRelationshipLabels(
        paths,
        layout,
        view,
        nodeLabels,
        viewport,
        [],
        edges,
      );
      expect(labels.map((label) => label.text).sort(), `zoom ${scale}`).toEqual(
        ["Placed by", "Places"],
      );
      const actualNodeLabels = cullGraphLabels(
        layout,
        edges,
        view,
        null,
        viewport,
        [],
      );
      const actualLabels = cullRelationshipLabels(
        paths,
        layout,
        view,
        actualNodeLabels,
        viewport,
        [],
        edges,
      );
      expect(
        actualLabels.map((label) => label.text).sort(),
        `actual node labels at zoom ${scale}`,
      ).toEqual(["Placed by", "Places"]);
      previous = cullRelationshipLabels(
        paths,
        layout,
        view,
        actualNodeLabels,
        viewport,
        [],
        edges,
        undefined,
        previous,
      );
      expect(
        previous.map((label) => label.text).sort(),
        `stable labels at zoom ${scale}`,
      ).toEqual(["Placed by", "Places"]);
      for (const label of actualLabels) {
        const own = paths.find(
          (path) => path.edge.relationship?.name === label.id,
        )!;
        const other = paths.find((path) => path !== own)!;
        const ownDistance = distanceToCurve(own.d, label.x, label.y) * scale;
        expect(ownDistance).toBeLessThanOrEqual(20.1);
        expect(ownDistance).toBeLessThanOrEqual(
          distanceToCurve(other.d, label.x, label.y) * scale + 0.1,
        );
        expect(ownDistance).toBeLessThanOrEqual(
          distanceToCurve("M 535 346 L 590 286", label.x, label.y) * scale +
            0.1,
        );
      }
    }
    expect(
      cullRelationshipLabels(
        paths,
        layout,
        { x: 5000, y: 5000, scale: 3 },
        [],
        viewport,
        [],
        edges,
      ),
    ).toEqual([]);
  });

  it("culls relationship labels when their curves are completely offscreen", () => {
    const { layout, paths, edges } = ontologyLabelFixture();
    expect(
      cullRelationshipLabels(
        paths,
        layout,
        { x: 5000, y: 5000, scale: 3 },
        [],
        { width: 1104, height: 692 },
        [],
        edges,
      ),
    ).toEqual([]);
  });

  it("keeps both ontology-demo relationship labels readable near a table at 1440x900", () => {
    const layout = layoutDomainGraph(typedGraph());
    const customer = {
      ...layout.nodes.find((node) => node.id === "page:customer")!,
      x: 690,
      y: 278,
      r: 31,
    };
    const order = {
      ...layout.nodes.find((node) => node.id === "page:order")!,
      x: 700,
      y: 378,
      r: 31,
    };
    const tableNode = {
      ...layout.nodes.find((node) => node.id === "table:acme.sales.customers")!,
      x: 590,
      y: 286,
      r: 22,
    };
    layout.nodes = [customer, order, tableNode];
    const edges = [
      {
        type: "relationship" as const,
        from: customer.id,
        to: order.id,
        relationship: { name: "pages/2", label: "Places" },
      },
      {
        type: "relationship" as const,
        from: order.id,
        to: customer.id,
        relationship: { name: "pages/1", label: "Placed by" },
      },
    ];
    const paths = relationshipPaths(layout, edges);
    const mapping = {
      edge: {
        type: "mapping" as const,
        from: customer.id,
        to: tableNode.id,
        id: "mapping",
        label: "maps to",
      },
      x: 630,
      y: 335,
      d: "",
      bounds: { minX: 0, maxX: 1104, minY: 0, maxY: 692 },
    };
    const labels = cullRelationshipLabels(
      [mapping, ...paths],
      layout,
      { x: 0, y: 0, scale: 1 },
      [
        {
          id: tableNode.id,
          text: "customers",
          x: 590,
          y: 326,
          anchor: "middle",
          baseline: "central",
          box: { minX: 535, maxX: 645, minY: 318, maxY: 334 },
        },
      ],
      { width: 1104, height: 692 },
      [
        { minX: 625, maxX: 631, minY: 336, maxY: 351 },
        { minX: 640, maxX: 650, minY: 300, maxY: 317 },
        { minX: 654, maxX: 664, minY: 350, maxY: 370 },
      ],
    );
    const relations = labels.filter((label) => label.id.startsWith("pages/"));
    expect(relations.map((label) => label.text).sort()).toEqual([
      "Placed by",
      "Places",
    ]);
    expect(
      relations.find((label) => label.text === "Places")?.leader,
    ).toBeDefined();
    const places = relations.find((label) => label.text === "Places")!;
    const leader = places.leader as {
      x: number;
      y: number;
      endX: number;
      endY: number;
    };
    expect(leader.endX).toBeCloseTo(
      Math.max(places.box.minX, Math.min(leader.x, places.box.maxX)),
    );
    expect(leader.endY).toBeCloseTo(
      Math.max(places.box.minY, Math.min(leader.y, places.box.maxY)),
    );
    expect(
      Math.hypot(leader.endX - leader.x, leader.endY - leader.y),
    ).toBeLessThanOrEqual(20);
    for (let i = 0; i < 100; i++) {
      const t = i / 100;
      const x = leader.x + (leader.endX - leader.x) * t;
      const y = leader.y + (leader.endY - leader.y) * t;
      expect(
        x > places.box.minX &&
          x < places.box.maxX &&
          y > places.box.minY &&
          y < places.box.maxY,
      ).toBe(false);
      for (const other of labels.filter((label) => label !== places))
        expect(
          x > other.box.minX &&
            x < other.box.maxX &&
            y > other.box.minY &&
            y < other.box.maxY,
        ).toBe(false);
      for (const node of layout.nodes)
        expect(Math.hypot(x - node.x, y - node.y)).toBeGreaterThanOrEqual(
          node.r,
        );
    }
    expect(boxesIntersect(relations[0].box, relations[1].box)).toBe(false);
    for (const label of relations) {
      for (const other of labels.filter((other) => other !== label))
        expect(boxesIntersect(label.box, other.box)).toBe(false);
      expect(
        boxesIntersect(label.box, {
          minX: 535,
          maxX: 645,
          minY: 318,
          maxY: 334,
        }),
      ).toBe(false);
      for (const node of layout.nodes) {
        const dx = Math.max(
          label.box.minX - node.x,
          0,
          node.x - label.box.maxX,
        );
        const dy = Math.max(
          label.box.minY - node.y,
          0,
          node.y - label.box.maxY,
        );
        expect(Math.hypot(dx, dy)).toBeGreaterThanOrEqual(node.r);
      }
    }
    const zoom = { x: -1547, y: -672, scale: 3 };
    const zoomed = cullRelationshipLabels(
      [mapping, ...paths],
      layout,
      zoom,
      [],
      { width: 1104, height: 692 },
      [],
    );
    expect(
      zoomed
        .filter((label) => label.id.startsWith("pages/"))
        .map((label) => label.text)
        .sort(),
    ).toEqual(["Placed by", "Places"]);
    for (const label of zoomed)
      for (const node of layout.nodes) {
        const nodeX = node.x * zoom.scale + zoom.x;
        const nodeY = node.y * zoom.scale + zoom.y;
        const dx = Math.max(label.box.minX - nodeX, 0, nodeX - label.box.maxX);
        const dy = Math.max(label.box.minY - nodeY, 0, nodeY - label.box.maxY);
        expect(Math.hypot(dx, dy)).toBeGreaterThanOrEqual(node.r * zoom.scale);
      }
  });

  it("curves a mapping and untyped asset link apart while leaving unpaired untyped edges alone", () => {
    const pages = [
      create(PageSummarySchema, { name: "pages/class", pageType: "CLASS" }),
    ];
    const graph = buildDomainGraph(
      domain,
      [table("shop.sales.orders")],
      [],
      pages,
      [
        {
          pageId: "class",
          category: "SOURCE",
          assetType: "ASSET_TYPE_UC_TABLE",
          assetId: "shop.sales.orders",
        },
        {
          pageId: "class",
          category: "DATA_MAPPING",
          assetType: "ASSET_TYPE_UC_TABLE",
          assetId: "shop.sales.orders",
        },
      ],
    );
    const paths = relationshipPaths(layoutDomainGraph(graph), graph.edges);
    expect(paths.map((path) => path.edge.type).sort()).toEqual([
      "asset-link",
      "mapping",
    ]);
    expect(new Set(paths.map((path) => path.d)).size).toBe(2);
    expect(paths.every((path) => path.d.includes(" Q "))).toBe(true);
    expect(paths.some((path) => path.edge.type === "membership")).toBe(false);
  });

  it("separates parallel and antiparallel typed labels and keeps lone edges straight", () => {
    const layout = layoutDomainGraph(typedGraph());
    const a = {
      ...layout.nodes.find((node) => node.id === "page:customer")!,
      x: 250,
      y: 300,
      r: 15,
    };
    const b = {
      ...layout.nodes.find((node) => node.id === "page:order")!,
      x: 750,
      y: 300,
      r: 15,
    };
    layout.nodes = [a, b];
    const edge = (
      id: string,
      from: string,
      to: string,
      type: "class-link" | "mapping" | "property" = "class-link",
    ) => ({ type, from, to, id, label: id });
    const variants = [
      [edge("one", a.id, b.id), edge("two", a.id, b.id, "mapping")],
      [edge("one", a.id, b.id), edge("two", b.id, a.id, "property")],
    ];
    const viewport = { width: 1000, height: 600 };
    for (const edges of variants) {
      const paths = relationshipPaths(layout, edges);
      expect(new Set(paths.map((path) => path.d)).size).toBe(2);
      expect(new Set(paths.map((path) => `${path.x},${path.y}`)).size).toBe(2);
      const labels = cullRelationshipLabels(
        paths,
        layout,
        { x: 0, y: 0, scale: 1 },
        [],
        viewport,
        [],
      );
      expect(labels).toHaveLength(2);
      expect(boxesIntersect(labels[0].box, labels[1].box)).toBe(false);
      expect(
        relationshipPaths(layout, [...edges].reverse()).map((path) => [
          path.edge.id,
          path.d,
        ]),
      ).toEqual(paths.map((path) => [path.edge.id, path.d]));
    }
    const single = relationshipPaths(layout, [variants[0][0]])[0];
    expect(single.d).toContain(" L ");
    expect(single.d).not.toContain(" Q ");
    const values = single.d.match(/-?\d+(?:\.\d+)?/g)!.map(Number);
    expect(single.x).toBeCloseTo((values[0] + values[2]) / 2);
    expect(single.y).toBeCloseTo((values[1] + values[3]) / 2);

    layout.nodes = [
      { ...a, x: 500, y: 80 },
      { ...b, x: 500, y: 520 },
    ];
    const relations = [
      {
        type: "relationship" as const,
        from: a.id,
        to: b.id,
        relationship: { name: "pages/places", label: "Places" },
      },
      {
        type: "relationship" as const,
        from: b.id,
        to: a.id,
        relationship: { name: "pages/placed-by", label: "Placed by" },
      },
    ];
    const vertical = relationshipPaths(layout, relations);
    const verticalLabels = cullRelationshipLabels(
      vertical,
      layout,
      { x: 0, y: 0, scale: 1 },
      [],
      viewport,
      [],
    );
    expect(verticalLabels).toHaveLength(2);
    expect(boxesIntersect(verticalLabels[0].box, verticalLabels[1].box)).toBe(
      false,
    );
    for (const path of vertical) {
      const coords = path.d.match(/-?\d+(?:\.\d+)?/g)!.map(Number);
      expect(path.x).toBeCloseTo(
        coords[0] * 0.25 + coords[2] * 0.5 + coords[4] * 0.25,
      );
      expect(path.y).toBeCloseTo(
        coords[1] * 0.25 + coords[3] * 0.5 + coords[5] * 0.25,
      );
    }
  });

  it("separates the label midpoints of parallel self-loops", () => {
    const layout = layoutDomainGraph(typedGraph());
    const a = {
      ...layout.nodes.find((node) => node.id === "page:customer")!,
      x: 500,
      y: 300,
      r: 15,
    };
    layout.nodes = [a];
    const loops = ["one", "two"].map((id) => ({
      type: "relationship" as const,
      from: a.id,
      to: a.id,
      relationship: { name: `pages/${id}`, label: id },
    }));
    const paths = relationshipPaths(layout, loops);
    expect(new Set(paths.map((path) => path.d)).size).toBe(2);
    const labels = cullRelationshipLabels(
      paths,
      layout,
      { x: 0, y: 0, scale: 1 },
      [],
      { width: 1000, height: 600 },
      [],
    );
    expect(labels).toHaveLength(2);
    expect(boxesIntersect(labels[0].box, labels[1].box)).toBe(false);
  });

  it("keeps lanes stable across edge ordering and clips every arrow tip outside its destination circle", () => {
    const graph = typedGraph();
    const layout = layoutDomainGraph(graph);
    const paths = relationshipPaths(layout, graph.edges);
    const reversed = relationshipPaths(layout, [...graph.edges].reverse());
    const pair = paths.filter((path) => path.edge.from !== path.edge.to);
    expect(
      new Set(pair.map((path) => `${path.x.toFixed(3)},${path.y.toFixed(3)}`))
        .size,
    ).toBe(3);
    for (const path of paths) {
      expect(
        reversed.find(
          (other) =>
            other.edge.relationship!.name === path.edge.relationship!.name,
        )?.d,
      ).toBe(path.d);
      const coordinates = path.d
        .match(/-?\d+(?:\.\d+)?(?:e[+-]?\d+)?/g)!
        .map(Number);
      const destination = layout.nodes.find(
        (node) => node.id === path.edge.to,
      )!;
      const x = coordinates.at(-2)!;
      const y = coordinates.at(-1)!;
      expect(Math.hypot(x - destination.x, y - destination.y)).toBeGreaterThan(
        destination.r + 1,
      );
      expect(path.bounds.minX).toBeGreaterThanOrEqual(layout.bounds.minX);
      expect(path.bounds.maxX).toBeLessThanOrEqual(layout.bounds.maxX);
      expect(path.bounds.minY).toBeGreaterThanOrEqual(layout.bounds.minY);
      expect(path.bounds.maxY).toBeLessThanOrEqual(layout.bounds.maxY);
    }
    expect(
      paths.find((path) => path.edge.relationship!.name === "pages/refers")!.d,
    ).toContain("C");
  });

  it("fits distinct self-loops and their arrowheads inside both viewports", () => {
    const pages = typedPages();
    pages.push(
      create(PageSummarySchema, { ...pages[7], name: "pages/refers-again" }),
    );
    const graph = buildDomainGraph(domain, [], [], pages, []);
    const layout = layoutDomainGraph(graph);
    const paths = relationshipPaths(layout, graph.edges);
    expect(
      new Set(
        paths
          .filter((path) => path.edge.from === path.edge.to)
          .map((path) => path.d),
      ).size,
    ).toBe(2);
    for (const viewport of [
      { width: 1102, height: 692 },
      { width: 626, height: 512 },
    ]) {
      const view = fitGraphView(layout, viewport);
      for (const path of paths) {
        expect(path.bounds.minX * view.scale + view.x).toBeGreaterThanOrEqual(
          LEGEND_RESERVE.width,
        );
        expect(path.bounds.maxX * view.scale + view.x).toBeLessThanOrEqual(
          viewport.width - CONTROLS_RESERVE.width,
        );
        expect(path.bounds.minY * view.scale + view.y).toBeGreaterThanOrEqual(
          0,
        );
        expect(path.bounds.maxY * view.scale + view.y).toBeLessThanOrEqual(
          viewport.height,
        );
      }
    }
  });

  it("culls relationship labels against every full circle, node label, prior edge label, overlay and viewport", () => {
    const graph = typedGraph();
    const layout = layoutDomainGraph(graph);
    layout.nodes = [{ ...layout.nodes[0], x: 300, y: 100, r: 20 }];
    const edge = graph.edges.find((edge) => edge.type === "relationship")!;
    const path = {
      edge,
      x: 200,
      y: 100,
      d: "",
      bounds: { minX: 0, minY: 0, maxX: 400, maxY: 200 },
    };
    const view = { x: 0, y: 0, scale: 1 };
    const viewport = { width: 400, height: 200 };
    const visible = cullRelationshipLabels(
      [path, path],
      layout,
      view,
      [],
      viewport,
      [],
    );
    expect(visible.map((label) => label.text)).toEqual(["Buys"]);
    expect(visible[0].box).toMatchObject({ minY: 92, maxY: 108 });
    expect(
      cullRelationshipLabels([path], layout, view, visible, viewport, []),
    ).toEqual([]);
    expect(
      cullRelationshipLabels([path], layout, view, [], viewport, [
        { minX: 180, maxX: 220, minY: 90, maxY: 110 },
      ]),
    ).toEqual([]);
    expect(
      cullRelationshipLabels(
        [{ ...path, x: 300 }],
        layout,
        view,
        [],
        viewport,
        [],
      ),
    ).toEqual([]);
    for (const [x, y] of [
      [-200, 0],
      [200, 0],
      [0, -100],
      [0, 100],
    ]) {
      expect(
        cullRelationshipLabels(
          [path],
          layout,
          { ...view, x, y },
          [],
          viewport,
          [],
        ),
      ).toEqual([]);
    }
    const longPath = {
      ...path,
      edge: {
        ...edge,
        relationship: { name: "pages/wide", label: "W".repeat(70) },
      },
    };
    const shortened = cullRelationshipLabels(
      [longPath],
      { ...layout, nodes: [] },
      view,
      [],
      viewport,
      [],
    );
    expect(shortened[0].text).toBe(`${"W".repeat(27)}…`);
  });

  it("adds edge labels without changing node labels or their full-circle clearance in the typed showcase", () => {
    const graph = typedShowcaseGraph();
    const layout = layoutDomainGraph(graph);
    const paths = relationshipPaths(layout, graph.edges);
    for (const viewport of [
      { width: 1102, height: 692 },
      { width: 626, height: 512 },
    ]) {
      for (const scale of [0.3, 1, 3]) {
        const view = { ...fitGraphView(layout, viewport), scale };
        const nodeLabels = cullGraphLabels(
          layout,
          graph.edges,
          view,
          "page:customer",
          viewport,
        );
        const before = structuredClone(nodeLabels);
        const labels = cullRelationshipLabels(
          paths,
          layout,
          view,
          nodeLabels,
          viewport,
          [],
        );
        expect(nodeLabels).toEqual(before);
        for (const label of labels) {
          expect(label.box.minX).toBeGreaterThanOrEqual(0);
          expect(label.box.maxX).toBeLessThanOrEqual(viewport.width);
          expect(label.box.minY).toBeGreaterThanOrEqual(0);
          expect(label.box.maxY).toBeLessThanOrEqual(viewport.height);
          for (const other of [
            ...nodeLabels,
            ...labels.filter((other) => other !== label),
          ])
            expect(boxesIntersect(label.box, other.box)).toBe(false);
          for (const node of layout.nodes)
            expect(
              circleBoxGap(
                node.x * scale + view.x,
                node.y * scale + view.y,
                node.r * scale,
                label.box,
              ),
            ).toBeGreaterThanOrEqual(0);
        }
      }
    }
  });
});

describe("screen-space labels", () => {
  it("keeps selected ontology-demo node labels attached or nearest-own at docked fit", () => {
    const graph = seededOntologyGraph(),
      layout = layoutDomainGraph(graph),
      paths = relationshipPaths(layout, graph.edges);
    const failures: string[] = [];
    for (const size of [
      { full: 1104, dock: 816, height: 692 },
      { full: 944, dock: 656, height: 512 },
    ]) {
      const frame = (
        width: number,
        selected: string | null,
        previous: ReturnType<typeof cullRelationshipLabels>,
      ) => {
        const viewport = { width, height: size.height },
          view = fitGraphView(layout, viewport);
        const obstacles = [
          {
            minX: 0,
            maxX: LEGEND_RESERVE.width,
            minY: size.height - LEGEND_RESERVE.height,
            maxY: size.height,
          },
          {
            minX: width - CONTROLS_RESERVE.width,
            maxX: width,
            minY: size.height - 144,
            maxY: size.height,
          },
        ];
        const reservation = reservePriorityGraphLabels(
          layout,
          graph.edges,
          paths,
          view,
          selected,
          viewport,
          obstacles,
          previous,
        );
        const nodes = cullGraphLabels(
          layout,
          graph.edges,
          view,
          selected,
          viewport,
          [...obstacles, ...reservation.obstacles],
        );
        const work = {
          candidates: reservation.used,
          start: reservation.used,
          reserved: reservation.reserved,
        };
        const inline = cullRelationshipLabels(
          paths,
          layout,
          view,
          nodes,
          viewport,
          obstacles,
          graph.edges,
          work,
          previous,
          selected,
        );
        const edges = addRelationshipCallouts(
          paths,
          layout,
          view,
          nodes,
          inline,
          viewport,
          obstacles,
          { candidates: 0, previous, selectedId: selected },
        );
        const repairWork = { candidates: 0 };
        const repaired = repairSelectedNodeLabels(
          layout,
          view,
          selected,
          nodes,
          edges,
          viewport,
          obstacles,
          repairWork,
        );
        expect(repaired.map((label) => label.id)).toEqual(
          nodes.map((label) => label.id),
        );
        expect(repairWork.candidates).toBeLessThanOrEqual(
          NODE_LABEL_REPAIR_CANDIDATE_BUDGET,
        );
        return { nodes: repaired, edges, view, obstacles };
      };
      const initial = frame(size.full, null, []);
      for (const name of ["Order", "Customer"]) {
        const selected = layout.nodes.find(
          (node) => node.name === name && node.pageType === "CLASS",
        )!;
        const result = frame(size.dock, selected.id, initial.edges);
        const mappingNode = layout.nodes.find(
          (node) => node.fullName === "acme_enterprise.sales.order_margins",
        )!;
        expect(
          result.nodes.find((label) => label.id === mappingNode.id)?.text,
        ).toBe("order_margins");
        for (const label of result.nodes) {
          const owner = layout.nodes.find((node) => node.id === label.id)!;
          const own = circleBoxGap(
            owner.x * result.view.scale + result.view.x,
            owner.y * result.view.scale + result.view.y,
            owner.r * result.view.scale,
            label.box,
          );
          const nearest = Math.min(
            ...layout.nodes
              .filter((node) => node.id !== owner.id)
              .map((node) =>
                circleBoxGap(
                  node.x * result.view.scale + result.view.x,
                  node.y * result.view.scale + result.view.y,
                  node.r * result.view.scale,
                  label.box,
                ),
              ),
          );
          if (own > 8 && nearest + 1e-6 < own)
            failures.push(
              `${size.dock}x${size.height} ${name}: ${label.text} own=${own.toFixed(2)} nearest=${nearest.toFixed(2)}`,
            );
          if (own > 8)
            expect(nodeLabelLeader(owner, label, result.view)).toBeDefined();
          for (const other of [
            ...result.nodes.filter((item) => item.id !== label.id),
            ...result.edges,
          ])
            expect(
              boxesIntersect(label.box, other.box),
              `${name}: ${label.text} overlaps ${other.text}`,
            ).toBe(false);
          for (const obstacle of result.obstacles)
            expect(boxesIntersect(label.box, obstacle)).toBe(false);
          for (const other of layout.nodes.filter(
            (node) => node.id !== owner.id,
          ))
            expect(
              circleBoxGap(
                other.x * result.view.scale + result.view.x,
                other.y * result.view.scale + result.view.y,
                other.r * result.view.scale,
                label.box,
              ),
            ).toBeGreaterThanOrEqual(-1e-6);
        }
      }
    }
    if (failures.length)
      console.error("SELECTED-NODE-DRIFT", JSON.stringify(failures));
    expect(failures).toEqual([]);
  });

  it("moves only misleading node labels and preserves them when no safe repair fits", () => {
    const layout = layoutDomainGraph(typedGraph());
    const a = {
      ...layout.nodes.find((node) => node.id === "page:customer")!,
      x: 100,
      y: 100,
      r: 10,
    };
    const b = {
      ...layout.nodes.find((node) => node.id === "page:order")!,
      x: 300,
      y: 100,
      r: 10,
    };
    layout.nodes = [a, b];
    const displaced = {
      id: a.id,
      text: "Owner",
      x: 245,
      y: 100,
      anchor: "middle" as const,
      baseline: "central" as const,
      box: { minX: 225, maxX: 265, minY: 92, maxY: 108 },
    };
    const stable = {
      id: b.id,
      text: "Other",
      x: 300,
      y: 180,
      anchor: "middle" as const,
      baseline: "central" as const,
      box: { minX: 280, maxX: 320, minY: 172, maxY: 188 },
    };
    const callout = {
      id: "pages/callout",
      text: "Callout",
      x: 136,
      y: 100,
      anchor: "middle" as const,
      baseline: "central" as const,
      box: { minX: 116, maxX: 156, minY: 92, maxY: 108 },
      callout: true as const,
    };
    const labels = [displaced, stable],
      view = { x: 0, y: 0, scale: 1 },
      viewport = { width: 600, height: 400 },
      work = { candidates: 0 };
    const repaired = repairSelectedNodeLabels(
      layout,
      view,
      a.id,
      labels,
      [callout],
      viewport,
      [],
      work,
    );
    expect(repaired.map((label) => label.id)).toEqual(
      labels.map((label) => label.id),
    );
    expect(repaired[0].box).not.toEqual(displaced.box);
    expect(repaired[1]).toEqual(stable);
    expect(boxesIntersect(repaired[0].box, callout.box)).toBe(false);
    expect(boxesIntersect(repaired[0].box, stable.box)).toBe(false);
    const own = circleBoxGap(a.x, a.y, a.r, repaired[0].box),
      other = circleBoxGap(b.x, b.y, b.r, repaired[0].box);
    expect(
      own <= 8 || (own <= other && nodeLabelLeader(a, repaired[0], view)),
    ).toBeTruthy();
    expect(work.candidates).toBeLessThanOrEqual(
      NODE_LABEL_REPAIR_CANDIDATE_BUDGET,
    );
    const reverse = repairSelectedNodeLabels(
      layout,
      view,
      a.id,
      [...labels].reverse(),
      [callout],
      viewport,
      [],
    );
    expect(reverse.find((label) => label.id === a.id)).toEqual(repaired[0]);
    expect(
      repairSelectedNodeLabels(
        layout,
        view,
        null,
        labels,
        [callout],
        viewport,
        [],
      ),
    ).toEqual(labels);
    const obstacles = [
      { minX: 0, maxX: 225, minY: 0, maxY: 400 },
      { minX: 265, maxX: 600, minY: 0, maxY: 400 },
      { minX: 225, maxX: 265, minY: 0, maxY: 92 },
      { minX: 225, maxX: 265, minY: 108, maxY: 400 },
    ];
    const unchanged = repairSelectedNodeLabels(
      layout,
      view,
      a.id,
      [displaced],
      [],
      viewport,
      obstacles,
      work,
    );
    expect(unchanged).toEqual([displaced]);
    expect(work.candidates).toBeLessThanOrEqual(
      NODE_LABEL_REPAIR_CANDIDATE_BUDGET,
    );
  });

  it.each([
    { width: 1102, height: 692 },
    { width: 914, height: 512 },
    { width: 626, height: 512 },
  ])(
    "never changes showcase node-label counts during repair at $width x $height",
    (viewport) => {
      const graph = showcaseGraph(),
        layout = layoutDomainGraph(graph);
      const view = fitGraphView(
        layout,
        viewport,
        { width: 0, height: 0 },
        CONTROLS_RESERVE,
      );
      const obstacles = [
        {
          minX: 0,
          maxX: 80,
          minY: viewport.height - 45,
          maxY: viewport.height,
        },
        {
          minX: viewport.width - 64,
          maxX: viewport.width,
          minY: viewport.height - 144,
          maxY: viewport.height,
        },
      ];
      for (const selected of [null, "t0"]) {
        const labels = cullGraphLabels(
            layout,
            graph.edges,
            view,
            selected,
            viewport,
            obstacles,
          ),
          work = { candidates: 0 };
        const repaired = repairSelectedNodeLabels(
          layout,
          view,
          selected,
          labels,
          [],
          viewport,
          obstacles,
          work,
        );
        expect(repaired.map((label) => label.id)).toEqual(
          labels.map((label) => label.id),
        );
        expect(work.candidates).toBeLessThanOrEqual(
          NODE_LABEL_REPAIR_CANDIDATE_BUDGET,
        );
      }
    },
  );

  it("starts leaders immediately beyond eight pixels and clips both ends", () => {
    const node = {
      ...layoutDomainGraph(typedGraph()).nodes.find(
        (item) => item.id === "page:customer",
      )!,
      x: 100,
      y: 100,
      r: 20,
    };
    const view = { x: 30, y: 10, scale: 2 };
    const label = { box: { minX: 278, maxX: 350, minY: 200, maxY: 220 } };
    expect(nodeLabelLeader(node, label, view)).toBeUndefined();
    const leader = nodeLabelLeader(
      node,
      { box: { ...label.box, minX: 278.02 } },
      view,
    )!;
    expect(leader).toBeDefined();
    expect(leader.x).toBeCloseTo(120);
    expect(leader.y).toBeCloseTo(100);
    expect(leader.endX).toBeCloseTo(124.01);
    expect(leader.endY).toBeCloseTo(100);
  });

  it.each([
    ["Customer", false],
    ["Order", false],
    ["Customer", true],
    ["Order", true],
  ] as const)(
    "keeps docked 1280 node labels tied to their own circles: %s, long=%s",
    (selectedName, includeLong) => {
      const graph = seededOntologyGraph(false, includeLong);
      const layout = layoutDomainGraph(graph);
      const paths = relationshipPaths(layout, graph.edges);
      const selected = layout.nodes.find((node) => node.name === selectedName)!;
      const viewport = { width: 656, height: 512 };
      const view = fitGraphView(layout, viewport);
      const obstacles = [
        {
          minX: 0,
          maxX: LEGEND_RESERVE.width,
          minY: viewport.height - LEGEND_RESERVE.height,
          maxY: viewport.height,
        },
        {
          minX: viewport.width - CONTROLS_RESERVE.width,
          maxX: viewport.width,
          minY: viewport.height - 144,
          maxY: viewport.height,
        },
      ];
      const reservation = reservePriorityGraphLabels(
        layout,
        graph.edges,
        paths,
        view,
        selected.id,
        viewport,
        obstacles,
      );
      const work = { candidates: 0 };
      const labels = cullGraphLabels(
        layout,
        graph.edges,
        view,
        selected.id,
        viewport,
        [...obstacles, ...reservation.obstacles],
        work,
      );
      expect(labels.length).toBeGreaterThan(0);
      expect(work.candidates).toBeLessThanOrEqual(30_000);
      const mappingNode = layout.nodes.find(
        (node) => node.fullName === "acme_enterprise.sales.order_margins",
      )!;
      expect(mappingNode).toBeDefined();
      for (const label of labels) {
        const owner = layout.nodes.find((node) => node.id === label.id)!;
        const ownGap = circleBoxGap(
          owner.x * view.scale + view.x,
          owner.y * view.scale + view.y,
          owner.r * view.scale,
          label.box,
        );
        expect(ownGap, `${selectedName}, ${label.text}`).toBeGreaterThanOrEqual(
          -1e-6,
        );
        const leader = nodeLabelLeader(owner, label, view);
        if (ownGap > 8 + 1e-6) {
          expect(leader, `${selectedName}, ${label.text}`).toBeDefined();
          if (!leader) throw new Error("missing node label leader");
          const startX = leader.x * view.scale + view.x,
            startY = leader.y * view.scale + view.y;
          const endX = leader.endX * view.scale + view.x,
            endY = leader.endY * view.scale + view.y;
          const centerX = owner.x * view.scale + view.x,
            centerY = owner.y * view.scale + view.y;
          expect(Math.hypot(startX - centerX, startY - centerY)).toBeCloseTo(
            owner.r * view.scale,
            6,
          );
          expect(endX).toBeCloseTo(
            Math.max(label.box.minX, Math.min(centerX, label.box.maxX)),
            6,
          );
          expect(endY).toBeCloseTo(
            Math.max(label.box.minY, Math.min(centerY, label.box.maxY)),
            6,
          );
          expect(Math.hypot(endX - startX, endY - startY)).toBeLessThanOrEqual(
            192 + 1e-6,
          );
        } else {
          expect(leader).toBeUndefined();
        }
        for (const other of layout.nodes.filter(
          (node) => node.id !== owner.id,
        )) {
          const gap = circleBoxGap(
            other.x * view.scale + view.x,
            other.y * view.scale + view.y,
            other.r * view.scale,
            label.box,
          );
          expect(gap).toBeGreaterThanOrEqual(-1e-6);
        }
      }
    },
  );

  it("still draws a leader when the route through surrounding circles is blocked", () => {
    const layout = layoutDomainGraph(typedGraph());
    const customer = {
      ...layout.nodes.find((node) => node.id === "page:customer")!,
      x: 200,
      y: 200,
      r: 15,
    };
    const ring = Array.from({ length: 8 }, (_, i) => ({
      ...customer,
      id: `blocker:${i}`,
      name: `blocker ${i}`,
      x: customer.x + 25 * Math.cos((i * Math.PI) / 4),
      y: customer.y + 25 * Math.sin((i * Math.PI) / 4),
      r: 10,
    }));
    layout.nodes = [customer, ...ring];
    const work = { candidates: 0 };
    const labels = cullGraphLabels(
      layout,
      [],
      { x: 0, y: 0, scale: 1 },
      customer.id,
      { width: 600, height: 400 },
      [{ minX: 0, maxX: 600, minY: 160, maxY: 240 }],
      work,
    );
    const label = labels.find((item) => item.id === customer.id);
    expect(label).toBeDefined();
    if (!label) throw new Error("missing displaced label");
    expect(
      circleBoxGap(customer.x, customer.y, customer.r, label.box),
    ).toBeGreaterThan(8);
    const leader = nodeLabelLeader(customer, label, { x: 0, y: 0, scale: 1 });
    expect(leader).toBeDefined();
    if (!leader) throw new Error("missing node label leader");
    expect(
      Math.hypot(leader.x - customer.x, leader.y - customer.y),
    ).toBeCloseTo(customer.r, 6);
    expect(leader.endX).toBeCloseTo(
      Math.max(label.box.minX, Math.min(customer.x, label.box.maxX)),
      6,
    );
    expect(leader.endY).toBeCloseTo(
      Math.max(label.box.minY, Math.min(customer.y, label.box.maxY)),
      6,
    );
    const dx = leader.endX - leader.x,
      dy = leader.endY - leader.y;
    expect(
      ring.some((node) => {
        const t = Math.max(
          0,
          Math.min(
            1,
            ((node.x - leader.x) * dx + (node.y - leader.y) * dy) /
              (dx * dx + dy * dy),
          ),
        );
        return (
          Math.hypot(node.x - leader.x - t * dx, node.y - leader.y - t * dy) <
          node.r
        );
      }),
    ).toBe(true);
    expect(work.candidates).toBeLessThanOrEqual(30_000);
  });

  it.each([
    { width: 1102, height: 692, selected: false },
    { width: 914, height: 512, selected: false },
    { width: 626, height: 512, selected: false },
    { width: 1102, height: 692, selected: true },
    { width: 626, height: 512, selected: true },
  ])(
    "clips showcase leaders to their own nodes in $width x $height selected=$selected",
    (viewport) => {
      const graph = showcaseGraph(),
        layout = layoutDomainGraph(graph);
      const view = fitGraphView(
        layout,
        viewport,
        { width: 0, height: 0 },
        CONTROLS_RESERVE,
      );
      const obstacles = [
        {
          minX: 0,
          maxX: 80,
          minY: viewport.height - 45,
          maxY: viewport.height,
        },
        {
          minX: viewport.width - 64,
          maxX: viewport.width,
          minY: viewport.height - 144,
          maxY: viewport.height,
        },
      ];
      const work = { candidates: 0 };
      const labels = cullGraphLabels(
        layout,
        graph.edges,
        view,
        viewport.selected ? "t0" : null,
        viewport,
        obstacles,
        work,
      );
      let displaced = 0;
      for (const label of labels) {
        const owner = layout.nodes.find((node) => node.id === label.id)!;
        const center = {
          x: owner.x * view.scale + view.x,
          y: owner.y * view.scale + view.y,
        };
        const gap = circleBoxGap(
          center.x,
          center.y,
          owner.r * view.scale,
          label.box,
        );
        if (gap <= 8 + 1e-6) continue;
        displaced++;
        const leader = nodeLabelLeader(owner, label, view);
        expect(leader, label.text).toBeDefined();
        if (!leader) throw new Error("missing node label leader");
        const start = {
          x: leader.x * view.scale + view.x,
          y: leader.y * view.scale + view.y,
        };
        const end = {
          x: leader.endX * view.scale + view.x,
          y: leader.endY * view.scale + view.y,
        };
        expect(Math.hypot(start.x - center.x, start.y - center.y)).toBeCloseTo(
          owner.r * view.scale,
          6,
        );
        expect(end.x).toBeCloseTo(
          Math.max(label.box.minX, Math.min(center.x, label.box.maxX)),
          6,
        );
        expect(end.y).toBeCloseTo(
          Math.max(label.box.minY, Math.min(center.y, label.box.maxY)),
          6,
        );
        expect(
          Math.hypot(start.x - end.x, start.y - end.y),
        ).toBeLessThanOrEqual(192 + 1e-6);
      }
      expect(displaced).toBeGreaterThan(0);
      expect(work.candidates).toBeLessThanOrEqual(30_000);
    },
  );

  // The narrow docked canvas has 19 labels, including 11 tables, at full-circle clearance.
  it.each([
    { width: 1102, height: 692, minTables: 15, minLabels: 25 },
    { width: 814, height: 692, minTables: 15, minLabels: 25 },
    { width: 914, height: 512, minTables: 15, minLabels: 25 },
    { width: 626, height: 512, minTables: 11, minLabels: 19 },
  ])(
    "labels at least $minTables tables and $minLabels nodes in a $width x $height showcase canvas",
    ({ width, height, minTables, minLabels }) => {
      const viewport = { width, height };
      const graph = showcaseGraph();
      expect(graph.nodes).toHaveLength(70);
      expect(graph.edges).toHaveLength(167);
      const layout = layoutDomainGraph(graph);
      const view = fitGraphView(
        layout,
        viewport,
        { width: 0, height: 0 },
        CONTROLS_RESERVE,
      );
      const obstacles = [
        {
          minX: 0,
          minY: viewport.height - 45,
          maxX: 80,
          maxY: viewport.height,
        },
        {
          minX: viewport.width - 64,
          minY: viewport.height - 144,
          maxX: viewport.width,
          maxY: viewport.height,
        },
      ];
      const labels = cullGraphLabels(
        layout,
        graph.edges,
        view,
        null,
        viewport,
        obstacles,
      );
      const ids = new Set(labels.map((label) => label.id));
      const tables = graph.nodes.filter(
        (node) => node.type === "table" && ids.has(node.id),
      );
      console.info(
        `showcase labels ${viewport.width}x${viewport.height}: ${labels.length}, tables ${tables.length}`,
      );
      expect(tables.length).toBeGreaterThanOrEqual(minTables);
      expect(labels.length).toBeGreaterThanOrEqual(minLabels);
    },
  );

  it.each([
    { width: 1102, height: 692, minimum: 45 },
    { width: 914, height: 512, minimum: 35 },
  ])(
    "keeps all tables and at least $minimum labels clear of full circles at $width x $height",
    ({ width, height, minimum }) => {
      const graph = showcaseGraph();
      const layout = layoutDomainGraph(graph);
      const viewport = { width, height };
      const view = fitGraphView(
        layout,
        viewport,
        { width: 0, height: 0 },
        CONTROLS_RESERVE,
      );
      const labels = cullGraphLabels(
        layout,
        graph.edges,
        view,
        null,
        viewport,
        [
          {
            minX: viewport.width - 64,
            minY: viewport.height - 144,
            maxX: viewport.width,
            maxY: viewport.height,
          },
        ],
      );
      const ids = new Set(labels.map((label) => label.id));
      console.info(
        `full-circle showcase labels ${width}x${height}: ${labels.length}, tables ${graph.nodes.filter((node) => node.type === "table" && ids.has(node.id)).length}`,
      );
      expect(
        graph.nodes.filter((node) => node.type === "table" && ids.has(node.id)),
      ).toHaveLength(15);
      expect(labels.length).toBeGreaterThanOrEqual(minimum);
      for (const label of labels) {
        for (const node of layout.nodes) {
          if (node.id === label.id) continue;
          expect(
            circleBoxGap(
              node.x * view.scale + view.x,
              node.y * view.scale + view.y,
              node.r * view.scale,
              label.box,
            ),
          ).toBeGreaterThanOrEqual(-1e-6);
        }
      }
    },
  );

  it.each([
    { width: 1102, height: 692 },
    { width: 626, height: 512 },
  ])(
    "labels a degree-11 selection and its neighbours in a $width x $height canvas",
    (viewport) => {
      const graph = showcaseGraph();
      const selected = graph.nodes.find((node) => node.id === "t0")!;
      expect(selected.degree).toBe(11);
      const layout = layoutDomainGraph(graph);
      const view = fitGraphView(
        layout,
        viewport,
        { width: 0, height: 0 },
        CONTROLS_RESERVE,
      );
      const obstacles = [
        {
          minX: 0,
          minY: viewport.height - 45,
          maxX: 80,
          maxY: viewport.height,
        },
        {
          minX: viewport.width - 64,
          minY: viewport.height - 144,
          maxX: viewport.width,
          maxY: viewport.height,
        },
      ];
      const labels = cullGraphLabels(
        layout,
        graph.edges,
        view,
        selected.id,
        viewport,
        obstacles,
      );
      const ids = new Set(labels.map((label) => label.id));
      const neighbours = graph.edges
        .filter((edge) => edge.from === selected.id || edge.to === selected.id)
        .map((edge) => (edge.from === selected.id ? edge.to : edge.from));
      console.info(
        `showcase selection ${viewport.width}x${viewport.height}: ${neighbours.filter((id) => ids.has(id)).length}/11 neighbours`,
      );
      expect(neighbours).toHaveLength(11);
      expect(ids.has(selected.id)).toBe(true);
      for (const id of neighbours) expect(ids.has(id), id).toBe(true);
    },
  );
  it.each([
    { width: 1102, height: 692 },
    { width: 814, height: 692 },
  ])(
    "labels only visible nodes with bounded leaders at 3x in $width canvas",
    (viewport) => {
      const graph = showcaseGraph();
      const layout = layoutDomainGraph(graph);
      const view = {
        scale: 3,
        x: viewport.width / 2 - layout.cx * 3,
        y: viewport.height / 2 - layout.cy * 3,
      };
      for (const selectedId of [null, "t0"]) {
        const labels = cullGraphLabels(
          layout,
          graph.edges,
          view,
          selectedId,
          viewport,
        );
        expect(labels.length).toBeGreaterThan(0);
        expect(labels.length).toBeLessThan(layout.nodes.length);
        for (const label of labels) {
          const node = layout.nodes.find((item) => item.id === label.id)!;
          const x = node.x * view.scale + view.x,
            y = node.y * view.scale + view.y;
          expect(x).toBeGreaterThanOrEqual(0);
          expect(x).toBeLessThanOrEqual(viewport.width);
          expect(y).toBeGreaterThanOrEqual(0);
          expect(y).toBeLessThanOrEqual(viewport.height);
          const dx = Math.max(label.box.minX - x, 0, x - label.box.maxX);
          const dy = Math.max(label.box.minY - y, 0, y - label.box.maxY);
          expect(Math.hypot(dx, dy)).toBeLessThanOrEqual(
            node.r * view.scale + 192 + 1e-6,
          );
        }
      }
    },
  );

  it("keeps showcase labels clear of full circles at several scales", () => {
    const graph = showcaseGraph();
    const layout = layoutDomainGraph(graph);
    for (const scale of [0.3, 0.7, 1, 1.6, 3])
      expect(labelViolations(layout, graph, scale)).toEqual([]);
  });

  it("keeps labels apart from each other and full circles at several scales", () => {
    const graph = financeGraph();
    const layout = layoutDomainGraph(graph);
    for (const scale of [0.3, 0.7, 1, 3]) {
      const labels = cullGraphLabels(
        layout,
        graph.edges,
        { x: 0, y: 0, scale },
        null,
      );
      expect(labels.length).toBeGreaterThan(0);
      for (let i = 0; i < labels.length; i++) {
        for (let j = i + 1; j < labels.length; j++) {
          expect(boxesIntersect(labels[i].box, labels[j].box)).toBe(false);
        }
        for (const node of layout.nodes) {
          if (node.id === labels[i].id) continue;
          expect(
            circleBoxGap(
              node.x * scale,
              node.y * scale,
              node.r * scale,
              labels[i].box,
            ),
          ).toBeGreaterThanOrEqual(-1e-6);
        }
      }
    }
  });

  it("reserves enough width for wide glyphs in labels", () => {
    const graph = financeGraph();
    graph.nodes = graph.nodes.slice(0, 1);
    graph.edges = [];
    graph.nodes[0].name = "WWWWWWWW";
    const labels = cullGraphLabels(
      layoutDomainGraph(graph),
      graph.edges,
      { x: 0, y: 0, scale: 1 },
      null,
    );
    const label = labels.find((item) => item.id === "domain:finance")!;
    expect(label.box.maxX - label.box.minX).toBeGreaterThanOrEqual(96);
  });

  it("omits labels extending outside the viewport", () => {
    const graph = financeGraph();
    const layout = layoutDomainGraph(graph);
    const viewport = { width: 200, height: 100 };
    const labels = cullGraphLabels(
      layout,
      graph.edges,
      { x: 0, y: 0, scale: 1 },
      null,
      viewport,
    );
    for (const label of labels) {
      expect(label.box.minX).toBeGreaterThanOrEqual(0);
      expect(label.box.maxX).toBeLessThanOrEqual(viewport.width);
      expect(label.box.minY).toBeGreaterThanOrEqual(0);
      expect(label.box.maxY).toBeLessThanOrEqual(viewport.height);
    }
  });

  it("prioritizes all tables by degree after the domain", () => {
    const graph = financeGraph();
    const layout = layoutDomainGraph(graph);
    const labels = cullGraphLabels(
      layout,
      graph.edges,
      { x: 0, y: 0, scale: 1 },
      null,
    );
    expect(labels[0].id).toBe("domain:finance");
    const tables = labels.filter((label) => label.id.startsWith("table:"));
    expect(tables).toHaveLength(3);
    const degrees = tables.map(
      (label) => graph.nodes.find((node) => node.id === label.id)!.degree,
    );
    expect(degrees).toEqual([...degrees].sort((a, b) => b - a));
  });

  it("orders selection and neighbours before unrelated tables and pages", () => {
    const types: GraphNodeType[] = [
      "page",
      "page",
      "table",
      "domain",
      "page",
      "page",
      "table",
    ];
    const nodes = types.map((type, i) => ({
      id: `n${i}`,
      ref: `n${i}`,
      type,
      name: `Name ${i}`,
      fullName: `n${i}`,
      degree: i === 6 ? 4 : i === 5 ? 2 : 1,
      otherLinks: 0,
      x: 200 * i,
      y: 100,
      r: 10,
    }));
    const layout = {
      width: 1500,
      height: 300,
      cx: 0,
      cy: 0,
      bounds: { minX: 0, minY: 0, maxX: 1500, maxY: 300 },
      nodes,
      recovery: "none" as const,
    };
    const labels = cullGraphLabels(
      layout,
      [{ type: "page-link", from: "n0", to: "n1" }],
      { x: 0, y: 0, scale: 1 },
      "n0",
    );
    expect(labels.map((label) => label.id)).toEqual([
      "n3",
      "n0",
      "n1",
      "n6",
      "n2",
      "n5",
      "n4",
    ]);
  });

  it("retains longer table names", () => {
    expect(fitLabel("customer_accounts_monthly_summary", "table")).toHaveLength(
      32,
    );
  });
});

describe("showcase performance", () => {
  function fixture(count: number, edgeCount: number): DomainGraph {
    const nodes: DomainGraph["nodes"] = Array.from(
      { length: count },
      (_, i) => ({
        id: `n${i}`,
        ref: `n${i}`,
        type: i === 0 ? "domain" : i <= 15 ? "table" : "page",
        name: `Customer order semantic detail ${i}`,
        fullName: `entity${i}`,
        degree: 0,
        otherLinks: 0,
      }),
    );
    const edges: DomainGraph["edges"] = [];
    for (let i = 1; i <= 15; i++)
      edges.push({ type: "membership", from: "n0", to: `n${i}` });
    for (let i = 16; i < count && edges.length < edgeCount; i++) {
      for (let j = 1; j <= 15 && edges.length < edgeCount; j++)
        edges.push({ type: "asset-link", from: `n${i}`, to: `n${j}` });
    }
    for (const edge of edges) {
      nodes[Number(edge.from.slice(1))].degree++;
      nodes[Number(edge.to.slice(1))].degree++;
    }
    return { nodes, edges };
  }

  it("measures 70-node and 120-node layout and 120-node label culling", () => {
    for (const [count, edgeCount] of [
      [70, 167],
      [120, 300],
    ] as const) {
      const graph = fixture(count, edgeCount);
      expect(graph.edges).toHaveLength(edgeCount);
      const start = performance.now();
      const layout = layoutDomainGraph(graph);
      const layoutMs = performance.now() - start;
      const fit = fitView(
        layout.bounds,
        { width: 1102, height: 692 },
        LEGEND_RESERVE,
        CONTROLS_RESERVE,
      );
      for (let i = 0; i < 10; i++)
        cullGraphLabels(layout, graph.edges, fit, null);
      const samples = Array.from({ length: 20 }, () => {
        const start = performance.now();
        cullGraphLabels(layout, graph.edges, fit, null);
        return performance.now() - start;
      }).sort((a, b) => a - b);
      const median = samples[10];
      console.info(
        `showcase ${count} nodes/${edgeCount} edges: layout ${layoutMs.toFixed(2)} ms; cull median ${median.toFixed(3)} ms; fit ${fit.scale.toFixed(3)}`,
      );
      expect(median).toBeLessThan(50);
    }
  });

  it("bounds candidate work for 120 nodes with and without a docked selection", () => {
    const graph = fixture(120, 300);
    expect(graph.nodes.find((node) => node.id === "n1")?.degree).toBe(20);
    const layout = layoutDomainGraph(graph);
    for (const [viewport, selectedId] of [
      [{ width: 1102, height: 692 }, null],
      [{ width: 626, height: 512 }, "n1"],
    ] as const) {
      const view = fitGraphView(
        layout,
        viewport,
        { width: 0, height: 0 },
        CONTROLS_RESERVE,
      );
      const work = { candidates: 0 };
      const labels = cullGraphLabels(
        layout,
        graph.edges,
        view,
        selectedId,
        viewport,
        [],
        work,
      );
      console.info(
        `culling work ${viewport.width}x${viewport.height}, selected=${selectedId}: ${work.candidates} candidates, ${labels.length} labels`,
      );
      expect(labels.length).toBeGreaterThan(0);
      expect(work.candidates).toBeGreaterThan(labels.length);
      expect(work.candidates).toBeLessThan(30000);
      const samples = Array.from({ length: 20 }, () => {
        const start = performance.now();
        cullGraphLabels(layout, graph.edges, view, selectedId, viewport);
        return performance.now() - start;
      }).sort((a, b) => a - b);
      console.info(
        `culling median ${viewport.width}x${viewport.height}: ${samples[10].toFixed(3)} ms`,
      );
      expect(samples[10]).toBeLessThan(50);
    }
  });
});

describe("layoutDomainGraph", () => {
  it("is smaller than the pre-rework layout on the same 70-node fixture", () => {
    const layout = layoutDomainGraph(showcaseGraph());
    // The pre-rework layout at b1c38d9c^ produces 3106 x 2867 with
    // the page-only fixture. Keep the earlier, stricter height bound.
    expect(layout.width).toBeLessThan(3106);
    expect(layout.height).toBeLessThan(2866);
  });

  it("keeps the fixture's circles from touching", () => {
    circlesDoNotOverlap(financeGraph());
  });

  it("uses multiple compact bands for 60 outer nodes", () => {
    const graph = buildDomainGraph(
      domain,
      Array.from({ length: 8 }, (_, i) => table(`acme.sales.t${i}`)),
      Array.from({ length: 60 }, (_, i) =>
        fixturePage({
          name: `pages/s${i}`,
          displayName: `Long customer order semantics ${i}`,
        }),
      ),
      [],
      [],
    );
    const layout = layoutDomainGraph(graph);
    const radii = layout.nodes
      .filter((node) => node.type === "page")
      .map((node) => Math.hypot(node.x - layout.cx, node.y - layout.cy));
    expect(Math.max(...radii) - Math.min(...radii)).toBeGreaterThan(30);
    expect(Math.max(...radii.slice(0, 20))).toBeLessThan(
      Math.min(...radii.slice(20, 40)),
    );
    expect(Math.max(...radii.slice(20, 40))).toBeLessThan(
      Math.min(...radii.slice(40)),
    );
    expect(Math.max(layout.width, layout.height)).toBeLessThan(1100);
  });

  it("keeps a 60-outer-node domain from overlapping", () => {
    const tables = Array.from({ length: 8 }, (_, i) =>
      table(`acme.sales.t${i}`),
    );
    const extraPages = Array.from({ length: 30 }, (_, i) =>
      fixturePage({
        name: `pages/s${i}`,
        displayName: `PageDoc ${i}`,

        assetLinks:
          i % 4 === 0
            ? []
            : [link("ASSET_TYPE_UC_TABLE", `acme.sales.t${i % 8}`)],
      }),
    );
    const pages = Array.from({ length: 30 }, (_, i) =>
      page(`pages/p${i}`, `Page ${i}`),
    );
    const pageLinks: PageLinkRef[] = Array.from({ length: 30 }, (_, i) => ({
      pageId: `p${i}`,
      category: "RELATED_ASSETS",
      assetType: "ASSET_TYPE_UC_TABLE",
      assetId: `acme.sales.t${(i + 3) % 8}`,
    }));
    circlesDoNotOverlap(
      buildDomainGraph(domain, tables, extraPages, pages, pageLinks),
    );
  });

  it("orders outer nodes by the angle of their first table link", () => {
    const tables = [table("acme.sales.customers"), table("acme.sales.orders")];
    const extraPages = [
      fixturePage({
        name: "pages/near-orders",
        displayName: "Orders",
        assetLinks: [link("ASSET_TYPE_UC_TABLE", "acme.sales.orders")],
      }),
      fixturePage({
        name: "pages/near-customers",
        displayName: "Customers",
        assetLinks: [link("ASSET_TYPE_UC_TABLE", "acme.sales.customers")],
      }),
      fixturePage({ name: "pages/unlinked", displayName: "Unlinked" }),
    ];
    const layout = layoutDomainGraph(
      buildDomainGraph(domain, tables, extraPages, [], []),
    );
    // Table 0 (customers) sits at the top angle; the page linked to it
    // starts the outer ring, before the one linked to orders.
    const byId = new Map(layout.nodes.map((node) => [node.id, node]));
    const angle = (id: string) =>
      Math.atan2(byId.get(id)!.y - layout.cy, byId.get(id)!.x - layout.cx);
    expect(angle("page:near-customers")).toBeLessThan(
      angle("page:near-orders"),
    );
  });

  it("caps node radius by degree", () => {
    expect(nodeRadius(0)).toBe(10);
    expect(nodeRadius(4)).toBe(18);
    expect(nodeRadius(1000)).toBeLessThanOrEqual(28);
  });

  it("keeps a hub table apart from its small neighbours", () => {
    // 12 tables, one of them a hub that 30 pages link, the rest with
    // membership only: the review reproduced an overlap of 1.7 units here
    // with the old average-based ring radius.
    const tables = Array.from({ length: 12 }, (_, i) =>
      table(`acme.sales.t${i}`),
    );
    const extraPages = Array.from({ length: 30 }, (_, i) =>
      fixturePage({
        name: `pages/s${i}`,
        displayName: `Hub link ${i}`,
        assetLinks: [link("ASSET_TYPE_UC_TABLE", "acme.sales.t0")],
      }),
    );
    circlesDoNotOverlap(buildDomainGraph(domain, tables, extraPages, [], []));
  });

  it("keeps two adjacent hubs apart", () => {
    // 16 tables whose first two are adjacent hubs: the review reproduced an
    // overlap of 14.5 units here with the old ring radius.
    const tables = Array.from({ length: 16 }, (_, i) =>
      table(`acme.sales.t${i}`),
    );
    const extraPages = [
      ...Array.from({ length: 14 }, (_, i) =>
        fixturePage({
          name: `pages/a${i}`,
          displayName: `First hub ${i}`,
          assetLinks: [link("ASSET_TYPE_UC_TABLE", "acme.sales.t0")],
        }),
      ),
      ...Array.from({ length: 14 }, (_, i) =>
        fixturePage({
          name: `pages/b${i}`,
          displayName: `Second hub ${i}`,
          assetLinks: [link("ASSET_TYPE_UC_TABLE", "acme.sales.t1")],
        }),
      ),
    ];
    circlesDoNotOverlap(buildDomainGraph(domain, tables, extraPages, [], []));
  });

  it("keeps label boxes clear of each other and every other full circle", () => {
    // A finance-like domain: 3 tables and 15 outer nodes with realistic
    // page title lengths, where the first round's rings were too tight.
    const tables = [
      table("acme.sales.customers"),
      table("acme.sales.orders"),
      table("acme.sales.refunds"),
    ];
    const titles = [
      "Travel policy",
      "Customer table facts",
      "Active customer segment",
      "Refunds to customers",
      "Completed orders only",
      "Amounts in cents",
      "Fiscal calendar",
      "Sales channel",
      "Average order value",
      "Gross bookings",
      "Net revenue",
      "Test account flags",
      "Customer segment",
      "Refund reasons",
      "Orders to customers",
    ];
    const extraPages = titles.map((title, i) =>
      fixturePage({
        name: `pages/s${i}`,
        displayName: title,

        assetLinks:
          i % 5 === 4
            ? []
            : [link("ASSET_TYPE_UC_TABLE", tables[i % 3].fullName)],
      }),
    );
    const graph = buildDomainGraph(domain, tables, extraPages, [], []);
    labelsDoNotCollide(graph);
  });

  it("keeps label boxes clear of full circles on the 60-outer-node domain", () => {
    const tables = Array.from({ length: 8 }, (_, i) =>
      table(`acme.sales.t${i}`),
    );
    const extraPages = Array.from({ length: 30 }, (_, i) =>
      fixturePage({
        name: `pages/s${i}`,
        displayName: `Customer order semantics ${i}`,

        assetLinks:
          i % 4 === 0
            ? []
            : [link("ASSET_TYPE_UC_TABLE", `acme.sales.t${i % 8}`)],
      }),
    );
    const pages = Array.from({ length: 30 }, (_, i) =>
      page(`pages/p${i}`, `Revenue policy for team ${i}`),
    );
    const pageLinks: PageLinkRef[] = Array.from({ length: 30 }, (_, i) => ({
      pageId: `p${i}`,
      category: "RELATED_ASSETS",
      assetType: "ASSET_TYPE_UC_TABLE",
      assetId: `acme.sales.t${(i + 3) % 8}`,
    }));
    labelsDoNotCollide(
      buildDomainGraph(domain, tables, extraPages, pages, pageLinks),
    );
  });

  it("cuts labels to the character budget with an ellipsis", () => {
    expect(fitLabel("short")).toBe("short");
    expect(fitLabel("Active customer segment")).toBe("Active customer segment");
    expect(fitLabel("A very long customer segment description")).toHaveLength(
      28,
    );
  });

  // INT-14: Parallel coverage can push 300 d3-force simulations past 30 seconds.
  it("keeps the original 300 seeded domains clear of full-circle label collisions", () => {
    // Property test over seeded random domains: 1-12 tables with names up to
    // 40 characters (the review found 119 of 300 such domains colliding when
    // inner labels pointed inward), 0-60 outer nodes with titles up to 80
    // characters. Every layout must keep circles apart and every label box
    // clear of the other boxes and every other node's full circle.
    const random = seededRandom(20261211);
    const next = (max: number) => Math.floor(random() * (max + 1));
    const name = (prefix: string, maxChars: number) => {
      const length = 3 + next(maxChars - 3);
      return `${prefix}_${String(random()).slice(2, 2 + Math.max(1, length - prefix.length))}`;
    };
    const violations: string[] = [];
    for (
      let domainIndex = 0;
      domainIndex < 300 && violations.length === 0;
      domainIndex++
    ) {
      // The domain id varies too (1-40 characters): a long id makes the
      // centre label wide, and the inner ring must clear it in every
      // direction.
      const domainId = name("d", 40);
      const domain = create(DomainSchema, {
        name: `domains/${domainId}`,
        domainId,
        tagKey: "area",
      });
      const tables = Array.from({ length: 1 + next(11) }, (_, i) => {
        const fullName = `acme.sales.${name("t", 40)}_${i}`;
        next(1); // Preserve the generator's established sequence.
        return table(fullName);
      });
      const extraPages = Array.from({ length: next(60) }, (_, i) =>
        fixturePage({
          name: `pages/s${domainIndex}_${i}`,
          displayName: name("Page title", 80),

          assetLinks:
            next(4) === 0
              ? []
              : [
                  link(
                    "ASSET_TYPE_UC_TABLE",
                    tables[next(tables.length - 1)].fullName,
                  ),
                ],
        }),
      );
      const graph = buildDomainGraph(domain, tables, extraPages, [], []);
      const layout = layoutDomainGraph(graph);
      for (const scale of [0.3, 1, 3])
        violations.push(...labelViolations(layout, graph, scale));
      next(2); // Preserve the original generator sequence.
      const nodes = layout.nodes;
      for (let i = 0; i < nodes.length && violations.length === 0; i++) {
        for (let j = i + 1; j < nodes.length; j++) {
          const a = nodes[i];
          const b = nodes[j];
          if (Math.hypot(a.x - b.x, a.y - b.y) < a.r + b.r - 1e-6)
            violations.push(
              `domain ${domainIndex}: circles of ${a.id} and ${b.id} overlap`,
            );
        }
      }
    }
    expect(violations).toEqual([]);
  }, 120_000);

  // 250 seeded domains by default; set GRAPH_PROPERTY_DOMAINS=1000 for the full run.
  const PROPERTY_DOMAINS = (() => {
    const value = Number(process.env.GRAPH_PROPERTY_DOMAINS ?? 250);
    return Number.isInteger(value) && value > 0 ? value : 250;
  })();

  // Seeded domains cover short and long labels, pages, joins and varying degrees.
  it("keeps random domains clear of full-circle label collisions", async () => {
    const random = seededRandom(20261211);
    const next = (max: number) => Math.floor(random() * (max + 1));
    const name = (maxChars: number) => {
      const length = 1 + next(maxChars - 1);
      return Array.from({ length }, () =>
        String.fromCharCode(97 + next(25)),
      ).join("");
    };
    const violations: string[] = [];
    const recovery = { none: 0, collide: 0, seed: 0 };
    for (
      let domainIndex = 0;
      domainIndex < PROPERTY_DOMAINS && violations.length === 0;
      domainIndex++
    ) {
      // Let Vitest process worker messages during the instrumented run.
      if (domainIndex % 25 === 0)
        await new Promise((resolve) => setTimeout(resolve, 0));
      const domainId = name(40);
      const domain = create(DomainSchema, {
        name: `domains/${domainId}`,
        domainId,
        tagKey: "area",
      });
      const tables = Array.from({ length: 1 + next(11) }, (_, i) => {
        const suffix = String(i);
        const label =
          next(4) === 0 ? suffix : `${name(40 - suffix.length)}${suffix}`;
        next(1); // Preserve the generator's established sequence.
        return table(`acme.sales.${label}`);
      });
      const outerCount = next(100);
      const extraPageCount = next(outerCount);
      const extraPages = Array.from({ length: extraPageCount }, (_, i) =>
        fixturePage({
          name: `pages/s${domainIndex}_${i}`,
          displayName: name(80),

          assetLinks: Array.from({ length: next(4) }, () =>
            link(
              "ASSET_TYPE_UC_TABLE",
              tables[next(tables.length - 1)].fullName,
            ),
          ),
        }),
      );
      const pages = Array.from(
        { length: outerCount - extraPageCount },
        (_, i) => page(`pages/p${i}`, name(80)),
      );
      const pageLinks: PageLinkRef[] = pages.flatMap((_, i) =>
        Array.from({ length: next(4) }, () => ({
          pageId: `p${i}`,
          category: "RELATED_ASSETS",
          assetType: "ASSET_TYPE_UC_TABLE",
          assetId: tables[next(tables.length - 1)].fullName,
        })),
      );
      if (pages.length > 1)
        pageLinks.push({
          pageId: "p0",
          category: "SOURCE",
          assetType: "ASSET_TYPE_ACCOUNT_PAGE",
          assetId: "p1",
        });
      const graph = buildDomainGraph(
        domain,
        tables,
        extraPages,
        pages,
        pageLinks,
      );
      const layout = layoutDomainGraph(graph);
      for (const scale of [0.3, 1, 3])
        violations.push(...labelViolations(layout, graph, scale));
      recovery[layout.recovery]++;
      const nodes = layout.nodes;
      const radius = (node: PositionedNode) =>
        Math.hypot(node.x - layout.cx, node.y - layout.cy);
      const inner = Math.max(
        ...nodes.filter((node) => node.type === "table").map(radius),
      );
      const outer = Math.min(
        ...nodes.filter((node) => node.type === "page").map(radius),
      );
      if (inner >= outer)
        violations.push(`domain ${domainIndex}: rings are inverted`);
      for (let i = 0; i < nodes.length && violations.length === 0; i++) {
        for (let j = i + 1; j < nodes.length; j++) {
          const a = nodes[i];
          const b = nodes[j];
          if (Math.hypot(a.x - b.x, a.y - b.y) < a.r + b.r - 1e-6)
            violations.push(
              `domain ${domainIndex}: circles of ${a.id} and ${b.id} overlap`,
            );
        }
      }
    }
    console.info("Property recovery counts", recovery);
    expect(violations).toEqual([]);
    expect(recovery.none + recovery.collide + recovery.seed).toBe(
      PROPERTY_DOMAINS,
    );
  }, 120_000);

  it("moves linked nodes closer than the seeded rings", () => {
    const types: GraphNodeType[] = [
      "domain",
      "table",
      "table",
      "page",
      "page",
      "page",
    ];
    const names = ["finance", "customers", "orders", "one", "two", "three"];
    const nodes = types.map((type, i) => ({
      id: String(i),
      ref: String(i),
      type,
      name: names[i],
      fullName: String(i),
      degree: 1,
      otherLinks: 0,
    }));
    const graph: DomainGraph = {
      nodes,
      edges: [
        { type: "membership", from: "0", to: "1" },
        { type: "membership", from: "0", to: "2" },
        { type: "asset-link", from: "3", to: "1" },
        { type: "asset-link", from: "4", to: "2" },
        { type: "asset-link", from: "5", to: "1" },
      ],
    };
    const layout = layoutDomainGraph(graph);
    const byId = new Map(layout.nodes.map((node) => [node.id, node]));
    const mean =
      graph.edges
        .filter((edge) => edge.type === "asset-link")
        .reduce((sum, edge) => {
          const a = byId.get(edge.from)!;
          const b = byId.get(edge.to)!;
          return sum + Math.hypot(a.x - b.x, a.y - b.y);
        }, 0) / 3;
    // The seeded ring geometry for this fixture gives 180.64. At zero ticks
    // this assertion fails; the forces bring the linked pairs closer.
    expect(layout.recovery).toBe("none");
    expect(mean).toBeLessThan(176);
  });

  it("keeps the previously crowded graph safe with circle-only collision", () => {
    const lengths = [28, 34, 7, 9, 41, 30, 6, 33, 34];
    const titles = [
      7, 44, 50, 62, 40, 5, 48, 57, 40, 36, 68, 59, 66, 74, 74, 35, 55, 19, 25,
      17, 60, 12, 41,
    ];
    const links = [
      [8, 3],
      [8, 5],
      [],
      [1, 0],
      [4, 4, 7],
      [],
      [1, 3, 3, 6],
      [],
      [3, 4, 0, 7],
      [8],
      [2, 0, 8],
      [4, 3, 8, 7],
      [],
      [],
      [7, 7],
      [0],
      [],
      [7, 5, 1],
      [6, 1],
      [4, 1, 2, 0],
      [7, 1, 0, 6],
      [],
      [8, 1],
    ];
    const nodes: DomainGraph["nodes"] = [
      {
        id: "d",
        ref: "d",
        type: "domain",
        name: "d".repeat(33),
        fullName: "d",
        degree: lengths.length,
        otherLinks: 0,
      },
    ];
    const edges: DomainGraph["edges"] = [];
    lengths.forEach((length, i) => {
      nodes.push({
        id: `t${i}`,
        ref: `t${i}`,
        type: "table",
        name: "t".repeat(length),
        fullName: `t${i}`,
        degree: 1,
        otherLinks: 0,
      });
      edges.push({ type: "membership", from: "d", to: `t${i}` });
    });
    titles.forEach((length, i) => {
      nodes.push({
        id: `s${i}`,
        ref: `s${i}`,
        type: "page",
        name: "s".repeat(length),
        fullName: `s${i}`,
        degree: new Set(links[i]).size,
        otherLinks: 0,
      });
      for (const table of new Set(links[i])) {
        edges.push({ type: "asset-link", from: `s${i}`, to: `t${table}` });
        nodes[table + 1].degree++;
      }
    });
    const graph = { nodes, edges };
    circlesDoNotOverlap(graph);
    labelsDoNotCollide(graph);
  });

  // Page-only 68-node, 583-edge references exercise both recovery paths.
  // The original references were seeded with 2290971937 and 3248819309.
  const recoveryFixture = (
    seed: number,
    withTableLinks = false,
  ): DomainGraph => {
    const random = seededRandom(seed);
    const count = 68,
      tables = 25;
    const nodes: DomainGraph["nodes"] = Array.from(
      { length: count },
      (_, i) => ({
        id: `n${i}`,
        ref: `n${i}`,
        type: i === 0 ? "domain" : i <= tables ? "table" : "page",
        name: `n${i}`,
        fullName: `n${i}`,
        degree: 0,
        otherLinks: 0,
      }),
    );
    const edges: DomainGraph["edges"] = [];
    const seen = new Set<string>();
    const add = (
      type: "membership" | "page-link" | "asset-link",
      from: number,
      to: number,
    ) => {
      const key = `${type}:${Math.min(from, to)},${Math.max(from, to)}`;
      if (from !== to && !seen.has(key)) {
        seen.add(key);
        edges.push({ type, from: `n${from}`, to: `n${to}` });
      }
    };
    for (let i = 1; i <= tables; i++) add("membership", 0, i);
    if (withTableLinks) {
      add("asset-link", tables + 1, 1);
      add("asset-link", tables + 2, 2);
    }
    for (let i = 0; i < 10000 && edges.length < 583; i++) {
      const from = tables + 1 + Math.floor(random() * (count - tables - 1));
      const to = tables + 1 + Math.floor(random() * (count - tables - 1));
      add("page-link", from, to);
    }
    for (const edge of edges) {
      nodes[Number(edge.from.slice(1))].degree++;
      nodes[Number(edge.to.slice(1))].degree++;
    }
    return { nodes, edges };
  };

  it("resolves a dense graph with collide-only recovery", () => {
    const graph = recoveryFixture(1274836731);
    expect(graph.nodes).toHaveLength(68);
    expect(graph.edges).toHaveLength(583);
    const layout = layoutDomainGraph(graph);
    expect(layout.recovery).toBe("collide");
    circlesDoNotOverlap(graph);
    labelsDoNotCollide(graph);
    const radius = (node: (typeof layout.nodes)[number]) =>
      Math.hypot(node.x - layout.cx, node.y - layout.cy);
    expect(
      Math.max(
        ...layout.nodes.filter((node) => node.type === "table").map(radius),
      ),
    ).toBeLessThan(
      Math.min(
        ...layout.nodes.filter((node) => node.type === "page").map(radius),
      ),
    );
  });

  it("falls back to a safe seed when dense links invert or collide rings", () => {
    const graph = recoveryFixture(2, true);
    expect(
      graph.edges.filter((edge) => edge.type === "asset-link"),
    ).toHaveLength(2);
    expect(graph.nodes).toHaveLength(68);
    expect(graph.edges).toHaveLength(583);
    expect(layoutDomainGraph(graph).recovery).toBe("seed");
    circlesDoNotOverlap(graph);
    labelsDoNotCollide(graph);
  });

  it("is deterministic for the same input", () => {
    const first = layoutDomainGraph(financeGraph());
    const second = layoutDomainGraph(financeGraph());
    expect(second.nodes.map((node) => [node.id, node.x, node.y])).toEqual(
      first.nodes.map((node) => [node.id, node.x, node.y]),
    );
  });

  it("keeps every table inside every outer node's radius", () => {
    for (const graph of [
      financeGraph(),
      // The 60-outer-node domain: link forces pull nodes inward, and the
      // rings must survive them.
      buildDomainGraph(
        domain,
        Array.from({ length: 8 }, (_, i) => table(`acme.sales.t${i}`)),
        Array.from({ length: 30 }, (_, i) =>
          fixturePage({
            name: `pages/s${i}`,
            displayName: `Customer order semantics ${i}`,

            assetLinks:
              i % 4 === 0
                ? []
                : [link("ASSET_TYPE_UC_TABLE", `acme.sales.t${i % 8}`)],
          }),
        ),
        Array.from({ length: 30 }, (_, i) =>
          page(`pages/p${i}`, `Revenue policy for team ${i}`),
        ),
        Array.from({ length: 30 }, (_, i) => ({
          pageId: `p${i}`,
          category: "RELATED_ASSETS",
          assetType: "ASSET_TYPE_UC_TABLE",
          assetId: `acme.sales.t${(i + 3) % 8}`,
        })) satisfies PageLinkRef[],
      ),
    ]) {
      const layout = layoutDomainGraph(graph);
      const distance = (node: PositionedNode) =>
        Math.hypot(node.x - layout.cx, node.y - layout.cy);
      const maxTable = Math.max(
        ...layout.nodes.filter((node) => node.type === "table").map(distance),
      );
      const minOuter = Math.min(
        ...layout.nodes.filter((node) => node.type === "page").map(distance),
      );
      expect(minOuter).toBeGreaterThan(maxTable);
    }
  });
});

// A tiny LCG, so the property test's domains are reproducible.
function seededRandom(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state = (Math.imul(state, 1664525) + 1013904223) >>> 0;
    return state / 4294967296;
  };
}

const boxesIntersect = (a: LabelBox, b: LabelBox) =>
  a.minX < b.maxX && b.minX < a.maxX && a.minY < b.maxY && b.minY < a.maxY;

// Distance from a circle's edge to a box (0 when they touch or overlap).
const circleBoxGap = (
  x: number,
  y: number,
  r: number,
  box: LabelBox,
): number => {
  const dx = Math.max(box.minX - x, 0, x - box.maxX);
  const dy = Math.max(box.minY - y, 0, y - box.maxY);
  return Math.hypot(dx, dy) - r;
};

function labelViolations(
  layout: ReturnType<typeof layoutDomainGraph>,
  graph: DomainGraph,
  scale: number,
): string[] {
  const labels = cullGraphLabels(
    layout,
    graph.edges,
    { x: 0, y: 0, scale },
    null,
  );
  const violations: string[] = [];
  if (labels.length === 0) violations.push(`no labels at scale ${scale}`);
  for (let i = 0; i < labels.length; i++) {
    for (let j = i + 1; j < labels.length; j++) {
      if (boxesIntersect(labels[i].box, labels[j].box))
        violations.push(`${labels[i].id} intersects ${labels[j].id}`);
    }
    for (const node of layout.nodes) {
      if (node.id === labels[i].id) continue;
      if (
        circleBoxGap(
          node.x * scale,
          node.y * scale,
          node.r * scale,
          labels[i].box,
        ) < -1e-6
      )
        violations.push(`${labels[i].id} covers ${node.id}`);
    }
  }
  return violations;
}

function labelsDoNotCollide(graph: DomainGraph) {
  const layout = layoutDomainGraph(graph);
  for (const scale of [0.3, 1, 3])
    expect(labelViolations(layout, graph, scale)).toEqual([]);
}

describe("fitView", () => {
  // The canvas element is the window minus the sidebar, header and padding:
  // roughly 914x512 at 1280x720 and 1102x692 at 1440x900.
  const canvasSizes = [
    { width: 914, height: 512 },
    { width: 1102, height: 692 },
  ];

  it("keeps every node and label clear of the legend corner", () => {
    for (const viewport of canvasSizes) {
      const layout = layoutDomainGraph(financeGraph());
      const view = fitView(layout.bounds, viewport, LEGEND_RESERVE);
      const legend = {
        minX: 0,
        minY: viewport.height - LEGEND_RESERVE.height,
        maxX: LEGEND_RESERVE.width,
        maxY: viewport.height,
      };
      for (const label of cullGraphLabels(
        layout,
        financeGraph().edges,
        view,
        null,
        viewport,
        [legend],
      )) {
        const box = label.box;
        expect(boxesIntersect(box, legend)).toBe(false);
        expect(box.minX).toBeGreaterThanOrEqual(-1e-6);
        expect(box.minY).toBeGreaterThanOrEqual(-1e-6);
        expect(box.maxX).toBeLessThanOrEqual(viewport.width + 1e-6);
        expect(box.maxY).toBeLessThanOrEqual(viewport.height + 1e-6);
      }
      for (const node of layout.nodes) {
        expect(
          circleBoxGap(
            node.x * view.scale + view.x,
            node.y * view.scale + view.y,
            node.r * view.scale,
            legend,
          ),
        ).toBeGreaterThanOrEqual(-1e-6);
      }
    }
  });

  it("keeps circles and labels clear of the controls at each canvas size", () => {
    const layout = layoutDomainGraph(financeGraph());
    for (const viewport of [{ width: 560, height: 420 }, ...canvasSizes]) {
      const view = fitView(
        layout.bounds,
        viewport,
        LEGEND_RESERVE,
        CONTROLS_RESERVE,
      );
      const controls = {
        minX: viewport.width - 48,
        maxX: viewport.width - 12,
        minY: viewport.height - 168,
        maxY: viewport.height - 12,
      };
      for (const label of cullGraphLabels(
        layout,
        financeGraph().edges,
        view,
        null,
        viewport,
        [controls],
      )) {
        expect(boxesIntersect(label.box, controls)).toBe(false);
      }
      for (const node of layout.nodes) {
        expect(
          circleBoxGap(
            node.x * view.scale + view.x,
            node.y * view.scale + view.y,
            node.r * view.scale,
            controls,
          ),
        ).toBeGreaterThanOrEqual(-1e-6);
      }
      // Fill the available width so omitting the reserve cannot pass by chance.
      const wide = { minX: 0, minY: 0, maxX: 3000, maxY: 700 };
      const wideView = fitView(
        wide,
        viewport,
        LEGEND_RESERVE,
        CONTROLS_RESERVE,
      );
      expect(wide.maxX * wideView.scale + wideView.x).toBeLessThanOrEqual(
        viewport.width - CONTROLS_RESERVE.width - 12 + 1e-6,
      );
    }
  });

  it("fits small graphs up to 160% zoom", () => {
    const layout = layoutDomainGraph(financeGraph());
    const view = fitView(
      layout.bounds,
      { width: 4000, height: 3000 },
      LEGEND_RESERVE,
    );
    expect(view.scale).toBeCloseTo(1.6);
  });
});

describe("canvas resize", () => {
  it("refits automatic views and preserves manually adjusted views", () => {
    const view = { x: 110, y: -40, scale: 1.8 };
    const before = { width: 1000, height: 620 };
    const after = { width: 712, height: 620 };
    const fit = { x: 13, y: 42, scale: 0.8 };
    expect(resizeGraphView(view, before, after, fit, true)).toEqual(fit);
    expect(resizeGraphView(view, before, after, fit, false)).toEqual({
      x: -34,
      y: -40,
      scale: 1.8,
    });
  });

  it("uses a short deterministic content key", () => {
    const a = JSON.stringify(showcaseGraph());
    expect(graphContentKey(a)).toBe(graphContentKey(a));
    expect(graphContentKey(`${a}x`)).not.toBe(graphContentKey(a));
    expect(graphContentKey(a).length).toBeLessThan(40);
    expect(graphContentKey(a)).not.toContain("customer_lifetime_value_daily");
  });

  it("keeps the graph point under the canvas centre and preserves scale", () => {
    const view = { x: 110, y: -40, scale: 1.8 };
    const before = { width: 1000, height: 620 };
    const docked = { width: 712, height: 620 };
    const next = recenterGraphView(view, before, docked);
    expect(next).toEqual({ x: -34, y: -40, scale: 1.8 });
    expect(recenterGraphView(next, docked, before)).toEqual(view);
  });
});

describe("fitGraphView", () => {
  it("keeps small graphs at the fit-all view with the controls reserve", () => {
    const graph = financeGraph();
    const layout = layoutDomainGraph(graph);
    const viewport = { width: 914, height: 512 };
    expect(fitGraphView(layout, viewport)).toEqual(
      fitView(layout.bounds, viewport, LEGEND_RESERVE, CONTROLS_RESERVE),
    );
  });
});

describe("the SVG coordinate helpers", () => {
  it("maps a client point through the inverse screen CTM", () => {
    // Identity: the client point is the viewBox point.
    expect(
      clientToView({ a: 1, b: 0, c: 0, d: 1, e: 0, f: 0 }, 40, 25),
    ).toEqual({
      x: 40,
      y: 25,
    });
    // A square drawing letterboxed in a wider element: viewBox 0..600 mapped
    // to screen x 300..900, y 0..600, so a cursor 300px right of the element's
    // left edge is viewBox x 0, not a stretched 540.
    expect(
      clientToView({ a: 1, b: 0, c: 0, d: 1, e: 300, f: 0 }, 300, 120),
    ).toEqual({
      x: 0,
      y: 120,
    });
    // Half scale: viewBox 0..1200 shown in 600 screen pixels.
    expect(
      clientToView({ a: 0.5, b: 0, c: 0, d: 0.5, e: 0, f: 0 }, 300, 80),
    ).toEqual({
      x: 600,
      y: 160,
    });
    expect(clientToView(null, 5, 5)).toEqual({ x: 0, y: 0 });
  });

  it("reports the CTM's zoom factor for pan deltas", () => {
    expect(ctmScale({ a: 1, b: 0, c: 0, d: 1, e: 0, f: 0 })).toBe(1);
    expect(ctmScale({ a: 0.5, b: 0, c: 0, d: 0.5, e: 0, f: 0 })).toBe(0.5);
    expect(ctmScale({ a: 3, b: 0, c: 0, d: 3, e: 0, f: 0 })).toBe(3);
    expect(ctmScale(null)).toBe(1);
  });
});

it("connects an account-page link returned as a resource name", () => {
  const graph = buildDomainGraph(
    domain,
    [],
    [],
    [page("pages/a", "A"), page("pages/b", "B")],
    [
      {
        pageId: "a",
        category: "RELATED_ASSETS",
        assetType: "ASSET_TYPE_ACCOUNT_PAGE",
        assetId: "pages/b",
      },
    ],
  );
  expect(graph.edges).toContainEqual(
    expect.objectContaining({
      type: "page-link",
      from: "page:a",
      to: "page:b",
    }),
  );
});
