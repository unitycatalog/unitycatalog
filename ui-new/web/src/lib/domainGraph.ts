import type { Domain, DomainAsset } from "@/gen/uc/v1/domain_pb";
import type { PageSummary } from "@/gen/uc/v1/page_pb";
import { assetTypeKey } from "@/components/AssetLinkList";
import { pageIdOf } from "@/lib/typedPages";
import {
  forceCollide,
  forceLink,
  forceManyBody,
  forceRadial,
  forceSimulation,
  type SimulationLinkDatum,
  type SimulationNodeDatum,
} from "d3-force";

// The read-only domain graph: the domain at the centre, its tables on an inner
// ring and its pages on an outer ring, with edges from their asset links.
// Construction and layout are pure so the counts
// and geometry are unit-testable without rendering.

export type GraphNodeType = "domain" | "table" | "page";
export type GraphEdgeType =
  | "membership"
  | "asset-link"
  | "page-link"
  | "relationship"
  | "class-link"
  | "property"
  | "mapping";

export type GraphNode = {
  // "type:ref", unique per graph node.
  id: string;
  // The route identifier: the bare id for domain/page nodes, the full
  // name for tables.
  ref: string;
  type: GraphNodeType;
  // Short display name shown under the node.
  name: string;
  // Resource name used in the node title and accessible name.
  fullName: string;
  // Class and property pages remain ordinary page nodes.
  pageType?: string;
  // Edge count touching the node; set by buildDomainGraph.
  degree: number;
  // Links to assets that are not nodes (tables outside the domain, external
  // URLs); shown on the selection card.
  otherLinks: number;
};

export type GraphEdge = {
  type: GraphEdgeType;
  from: string;
  to: string;
  // Present only for directed relationship edges; the resource is their identity.
  relationship?: { name: string; label: string; cardinality?: string };
  // Other directed typed edges have a stable identity and a visible label.
  id?: string;
  label?: string;
};

export type DomainGraph = {
  nodes: GraphNode[];
  edges: GraphEdge[];
  unavailableRelationships?: number;
  unavailableProperties?: number;
  unavailableClassLinks?: number;
};

// One asset link of a page, flattened from the ListPageAssetLinks results of
// every category the UI reads (see PageDetails).
export type PageLinkRef = {
  pageId: string;
  category: string;
  assetType: string;
  assetId: string;
};

// The bare page id behind a "pages/{id}" resource name.
export const pageRef = (page: Pick<PageSummary, "name">) => pageIdOf(page.name);

export function buildDomainGraph(
  domain: Domain,
  assets: DomainAsset[],
  pages: PageSummary[],
  pageLinks: PageLinkRef[],
): DomainGraph {
  const nodes: GraphNode[] = [];
  // Table full name and page id to node id, so links can resolve targets.
  const tableIds = new Map<string, string>();
  const pageIds = new Map<string, string>();
  const otherLinks = new Map<string, number>();
  const bumpOther = (id: string) =>
    otherLinks.set(id, (otherLinks.get(id) ?? 0) + 1);

  const domainId = domain.domainId;
  const domainNodeId = `domain:${domainId}`;
  nodes.push({
    id: domainNodeId,
    ref: domainId,
    type: "domain",
    name: domainId,
    fullName: domain.name || `domains/${domainId}`,
    degree: 0,
    otherLinks: 0,
  });

  for (const asset of assets) {
    // Only tables are nodes; functions stay off the graph and links to them
    // count as other links.
    if (asset.securableType !== "table") continue;
    const id = `table:${asset.fullName}`;
    tableIds.set(asset.fullName, id);
    nodes.push({
      id,
      ref: asset.fullName,
      type: "table",
      name: asset.fullName.split(".").pop() ?? asset.fullName,
      fullName: asset.fullName,
      degree: 0,
      otherLinks: 0,
    });
  }

  for (const page of pages) {
    const ref = pageRef(page);
    pageIds.set(ref, `page:${ref}`);
    nodes.push({
      id: `page:${ref}`,
      ref,
      type: "page",
      name: page.displayName || ref,
      fullName: page.name || `pages/${ref}`,
      ...(page.pageType ? { pageType: page.pageType } : {}),
      degree: 0,
      otherLinks: 0,
    });
  }

  const classes = new Map(
    pages
      .filter(
        (page) =>
          page.pageType === "CLASS" &&
          (!page.domain || page.domain === domain.name),
      )
      .map((page) => [page.name, pageIds.get(pageRef(page))!]),
  );
  const classIds = new Set(classes.values());
  const classLinkLabels: Record<string, string> = {
    CHILD_OF: "subclass of",
    EQUIVALENT_TO: "equivalent to",
    REPLACES: "replaces",
  };

  // Untyped edges are undirected and de-duplicated by endpoint pair and type.
  const edges: GraphEdge[] = [];
  const seen = new Set<string>();
  const addEdge = (type: GraphEdgeType, a: string, b: string) => {
    const key = a < b ? `${type}:${a}|${b}` : `${type}:${b}|${a}`;
    if (seen.has(key)) return;
    seen.add(key);
    edges.push({ type, from: a, to: b });
  };

  for (const id of tableIds.values()) addEdge("membership", domainNodeId, id);

  const mappedAssetIds = new Set<string>();
  let unavailableClassLinks = 0;
  const addTypedEdge = (
    type: GraphEdgeType,
    from: string,
    to: string,
    label: string,
  ) => {
    const id = JSON.stringify([type, from, to, label]);
    if (seen.has(id)) return;
    seen.add(id);
    edges.push({ type, from, to, id, label });
  };
  for (const link of pageLinks) {
    const id = `page:${link.pageId}`;
    const type = assetTypeKey(link.assetType);
    if (Object.hasOwn(classLinkLabels, link.category)) {
      const target =
        type === "page" ? pageIds.get(pageIdOf(link.assetId)) : undefined;
      if (classIds.has(id)) {
        if (target && classIds.has(target))
          addTypedEdge(
            "class-link",
            id,
            target,
            classLinkLabels[link.category],
          );
        else unavailableClassLinks++;
      }
      continue;
    }
    if (link.category === "DATA_MAPPING") {
      if (!classIds.has(id) || type !== "table" || !link.assetId) continue;
      let target = tableIds.get(link.assetId);
      if (!target) {
        target = `${type}:${link.assetId}`;
        if (!mappedAssetIds.has(target)) {
          mappedAssetIds.add(target);
          nodes.push({
            id: target,
            ref: link.assetId,
            type: "table",
            name: link.assetId.split(".").pop() ?? link.assetId,
            fullName: link.assetId,
            degree: 0,
            otherLinks: 0,
          });
        }
      }
      addTypedEdge("mapping", id, target, "maps to");
      continue;
    }
    if (type === "table") {
      const target = tableIds.get(link.assetId);
      if (target) addEdge("asset-link", id, target);
      else bumpOther(id);
    } else if (type === "page") {
      const target = pageIds.get(pageIdOf(link.assetId));
      if (target && target !== id) addEdge("page-link", id, target);
      else bumpOther(id);
    } else {
      // External URLs and unknown target types draw no edge.
      bumpOther(id);
    }
  }

  // Preserve every untyped edge before deciding which relationship page nodes
  // can be replaced. A page with an incident untyped edge stays as its anchor.
  const untypedEndpoints = new Set(
    edges.flatMap((edge) => [edge.from, edge.to]),
  );
  const edgeOnlyPages = new Set<string>();
  const relationships = new Set<string>();
  let unavailableRelationships = 0;
  let unavailableProperties = 0;
  for (const page of pages) {
    if (page.pageType === "PROPERTY") {
      const target = classes.get(page.appliesTo ?? "");
      if (target)
        addTypedEdge(
          "property",
          `page:${pageRef(page)}`,
          target,
          "property of",
        );
      else unavailableProperties++;
      continue;
    }
    if (page.pageType !== "RELATIONSHIP") continue;
    const from = classes.get(page.origin ?? "");
    const to = classes.get(page.destination ?? "");
    if (!from || !to) {
      unavailableRelationships++;
      continue;
    }
    if (relationships.has(page.name)) continue;
    relationships.add(page.name);
    edges.push({
      type: "relationship",
      from,
      to,
      relationship: {
        name: page.name,
        label: page.displayName || pageRef(page),
        cardinality: page.cardinality,
      },
    });
    const id = pageIds.get(pageRef(page))!;
    // Off-graph non-ontology links are owned by this page. Incident untyped
    // edges also need their endpoint retained, as in the original graph.
    if (!untypedEndpoints.has(id) && !otherLinks.has(id)) edgeOnlyPages.add(id);
  }

  const degree = new Map<string, number>();
  for (const edge of edges) {
    degree.set(edge.from, (degree.get(edge.from) ?? 0) + 1);
    degree.set(edge.to, (degree.get(edge.to) ?? 0) + 1);
  }
  for (const node of nodes) {
    node.degree = degree.get(node.id) ?? 0;
    node.otherLinks = otherLinks.get(node.id) ?? 0;
  }

  return {
    nodes: nodes.filter((node) => !edgeOnlyPages.has(node.id)),
    edges,
    ...(unavailableRelationships ||
    unavailableProperties ||
    unavailableClassLinks
      ? {
          unavailableRelationships:
            unavailableRelationships +
            unavailableProperties +
            unavailableClassLinks,
        }
      : {}),
    ...(unavailableProperties ? { unavailableProperties } : {}),
    ...(unavailableClassLinks ? { unavailableClassLinks } : {}),
  };
}

export type LabelAnchor = "start" | "middle" | "end";
export type LabelBaseline = "auto" | "central" | "hanging";

export type NodeLabel = {
  x: number;
  y: number;
  anchor: LabelAnchor;
  baseline: LabelBaseline;
};

export type LabelBox = {
  minX: number;
  minY: number;
  maxX: number;
  maxY: number;
};

export type PositionedNode = GraphNode & {
  x: number;
  y: number;
  r: number;
};

export type GraphLayout = {
  width: number;
  height: number;
  cx: number;
  cy: number;
  // Bounding box of circles and relationship paths, in layout coordinates.
  bounds: { minX: number; minY: number; maxX: number; maxY: number };
  nodes: PositionedNode[];
  recovery: "none" | "collide" | "seed";
};

// A pan/zoom transform mapping layout coordinates to canvas pixels.
export type View = { x: number; y: number; scale: number };

export function recenterGraphView(
  view: View,
  previous: { width: number; height: number },
  next: { width: number; height: number },
): View {
  return {
    ...view,
    x: view.x + (next.width - previous.width) / 2,
    y: view.y + (next.height - previous.height) / 2,
  };
}

export function resizeGraphView(
  view: View,
  previous: { width: number; height: number },
  next: { width: number; height: number },
  fit: View,
  isAutoFit: boolean,
): View {
  return isAutoFit ? fit : recenterGraphView(view, previous, next);
}

// Two independent 32-bit hashes keep the history entry small while detecting
// changes to any graph content that affects the current layout or labels.
export function graphContentKey(content: string): string {
  let a = 2166136261;
  let b = 0x9e3779b9;
  for (let i = 0; i < content.length; i++) {
    const char = content.charCodeAt(i);
    a = Math.imul(a ^ char, 16777619);
    b = Math.imul(b ^ char, 2246822519);
  }
  return `${(a >>> 0).toString(16)}-${(b >>> 0).toString(16)}-${content.length}`;
}

// The compact legend card sits in the canvas's bottom-left corner and the
// zoom controls in the bottom-right; the fit keeps the graph out of both.
export const LEGEND_RESERVE = { width: 190, height: 260 };
export const CONTROLS_RESERVE = { width: 64 };

// fitView maps content between the reserved corners, capped at 160% zoom.
export function fitView(
  bounds: { minX: number; minY: number; maxX: number; maxY: number },
  viewport: { width: number; height: number },
  leftReserved: { width: number; height: number },
  rightReserved: { width: number } = { width: 0 },
): View {
  const pad = 12;
  const left = leftReserved.width + pad;
  const right = rightReserved.width + pad;
  const availW = Math.max(1, viewport.width - left - right);
  const availH = Math.max(1, viewport.height - 2 * pad);
  const w = Math.max(1, bounds.maxX - bounds.minX);
  const h = Math.max(1, bounds.maxY - bounds.minY);
  const scale = Math.min(availW / w, availH / h, 1.6);
  return {
    scale,
    x: left + (availW - w * scale) / 2 - bounds.minX * scale,
    y: pad + (availH - h * scale) / 2 - bounds.minY * scale,
  };
}

// Fit the whole graph, leaving room for the visible controls.
export function fitGraphView(
  layout: GraphLayout,
  viewport: { width: number; height: number },
  leftReserved: { width: number; height: number } = LEGEND_RESERVE,
  rightReserved: { width: number } = CONTROLS_RESERVE,
): View {
  return fitView(layout.bounds, viewport, leftReserved, rightReserved);
}

function boxesOverlap(a: LabelBox, b: LabelBox): boolean {
  return (
    a.minX < b.maxX && b.minX < a.maxX && a.minY < b.maxY && b.minY < a.maxY
  );
}

const MAX_RADIUS = 28;
// Clearance between neighbouring circles and between the rings.
const GAP = 10;
// Canvas padding around everything that is drawn.
const MARGIN = 24;
// The full name stays in the title when the visible label is shortened.
export const LABEL_CHARS = 28;

// Nodes grow with their degree, capped so hubs stay drawable.
export function nodeRadius(degree: number): number {
  return Math.min(10 + 4 * Math.sqrt(degree), MAX_RADIUS);
}

// fitLabel cuts a display name for the canvas: at most LABEL_CHARS characters
// with an ellipsis.
export function fitLabel(name: string, type: GraphNodeType = "page"): string {
  const limit = type === "table" ? 32 : LABEL_CHARS;
  return name.length > limit ? `${name.slice(0, limit - 1)}…` : name;
}

// Conservative 12px system-sans advances. Non-ASCII and wide glyphs retain
// the full-em reserve used before; narrower ASCII leaves room near nodes.
function edgeLabelWidth(text: string): number {
  return [...text].reduce(
    (width, char) =>
      width +
      (char.codePointAt(0)! > 127 || /[MW@mw#%&+<=>^~]/.test(char)
        ? 12
        : /[A-Z]/.test(char)
          ? 10
          : /[il .,:;'|!]/.test(char)
            ? 5
            : 8),
    2,
  );
}

export type VisibleGraphLabel = NodeLabel & {
  id: string;
  text: string;
  box: LabelBox;
  // The curve parameter lets a later view validate the same placement cheaply.
  curveT?: number;
  // Callouts may be farther from a curve than inline relationship labels.
  callout?: true;
  leader?: { x: number; y: number; endX: number; endY: number };
};

// Clip a displaced node label's leader to its circle and screen-space box.
export function nodeLabelLeader(
  node: PositionedNode,
  label: Pick<VisibleGraphLabel, "box">,
  view: View,
): VisibleGraphLabel["leader"] | undefined {
  const x = node.x * view.scale + view.x,
    y = node.y * view.scale + view.y;
  const endX = Math.max(label.box.minX, Math.min(x, label.box.maxX));
  const endY = Math.max(label.box.minY, Math.min(y, label.box.maxY));
  const dx = endX - x,
    dy = endY - y,
    distance = Math.hypot(dx, dy);
  const r = node.r * view.scale;
  if (distance <= r + 8) return undefined;
  return {
    x: (x + (dx * r) / distance - view.x) / view.scale,
    y: (y + (dy * r) / distance - view.y) / view.scale,
    endX: (endX - view.x) / view.scale,
    endY: (endY - view.y) / view.scale,
  };
}

// Boxes are in screen pixels; positions remain in layout coordinates for SVG.
export function cullGraphLabels(
  layout: GraphLayout,
  edges: GraphEdge[],
  view: View,
  selectedId: string | null,
  viewport?: { width: number; height: number },
  obstacles: LabelBox[] = [],
  work?: { candidates: number },
): VisibleGraphLabel[] {
  if (work) work.candidates = 0;
  const related = new Set<string>(selectedId ? [selectedId] : []);
  for (const edge of edges) {
    if (edge.from === selectedId) related.add(edge.to);
    if (edge.to === selectedId) related.add(edge.from);
  }
  const rank = (node: PositionedNode) =>
    node.type === "domain"
      ? 0
      : node.id === selectedId
        ? 1
        : related.has(node.id)
          ? 2
          : node.type === "table"
            ? 3
            : 4;
  const ordered = [...layout.nodes].sort(
    (a, b) =>
      rank(a) - rank(b) ||
      (rank(a) === 2 ? b.name.length - a.name.length : b.degree - a.degree),
  );
  const labels: VisibleGraphLabel[] = [];
  const hasSelectedClass =
    selectedId !== null &&
    layout.nodes.some(
      (node) =>
        node.id === selectedId &&
        node.type === "page" &&
        node.pageType === "CLASS",
    );
  const scale = view.scale;
  const circles = layout.nodes.map((node) => ({
    id: node.id,
    x: node.x * scale + view.x,
    y: node.y * scale + view.y,
    r: node.r * scale,
  }));
  // Index by horizontal strips, so a candidate only checks nearby geometry.
  const rowHeight = 24;
  const row = (y: number) => Math.floor(y / rowHeight);
  const circleRows = new Map<number, typeof circles>();
  const labelRows = new Map<number, VisibleGraphLabel[]>();
  const widths = new Map<string, number>();
  const makeOffsets = (count: number) => [
    0,
    ...Array.from({ length: count }, (_, i) => [
      (i + 1) * 16,
      -(i + 1) * 16,
    ]).flat(),
  ];
  const priorityOffsets = makeOffsets(11);
  const basicOffsets = makeOffsets(4);
  const priorityDistances = Array.from({ length: 10 }, (_, i) => i * 20);
  for (const circle of circles) {
    for (let y = row(circle.y - circle.r); y <= row(circle.y + circle.r); y++) {
      const entries = circleRows.get(y) ?? [];
      entries.push(circle);
      circleRows.set(y, entries);
    }
  }
  const hits = (box: LabelBox, id: string) => {
    for (let y = row(box.minY); y <= row(box.maxY); y++) {
      for (const label of labelRows.get(y) ?? [])
        if (boxesOverlap(label.box, box)) return true;
      for (const circle of circleRows.get(y) ?? []) {
        if (circle.id === id) continue;
        const dx = Math.max(box.minX - circle.x, 0, circle.x - box.maxX);
        const dy = Math.max(box.minY - circle.y, 0, circle.y - box.maxY);
        if (dx * dx + dy * dy < circle.r * circle.r) return true;
      }
    }
    return false;
  };
  for (const node of ordered) {
    const x = node.x * scale + view.x;
    const y = node.y * scale + view.y;
    if (
      viewport &&
      (x < 0 || x > viewport.width || y < 0 || y > viewport.height)
    )
      continue;
    const name = fitLabel(node.name, node.type);
    const text = name;
    // Approximate 12px sans glyph advances; wide glyphs get a full em.
    let width = widths.get(text);
    if (width === undefined) {
      width = [...text].reduce(
        (sum, char) =>
          sum +
          (/[MW@]/.test(char) || char.codePointAt(0)! > 255
            ? 12
            : /[mw]/.test(char)
              ? 10
              : /[A-Z]/.test(char)
                ? 9
                : /[ilI1 .,:;'|!]/.test(char)
                  ? 4
                  : 7),
        2,
      );
      widths.set(text, width);
    }
    const r = node.r * scale;
    const priority = rank(node) <= 3;
    const offsets = priority ? priorityOffsets : basicOffsets;
    const distances = priority ? priorityDistances : [0, 20];
    // Keep the domain label out of class-neighbour label space when possible.
    const sides =
      hasSelectedClass && node.type === "domain"
        ? (["right", "below", "above", "left"] as const)
        : (["right", "left", "below", "above"] as const);
    let placed = false;
    for (const distance of distances) {
      if (placed) break;
      // A side whose fixed coordinate is outside the viewport cannot fit at
      // any offset. Elide those placements without changing candidate order.
      const reach = r + 6 + distance;
      const sideFits = (side: (typeof sides)[number]) => {
        if (!viewport) return true;
        switch (side) {
          case "right":
            return x + reach >= 0 && x + reach + width <= viewport.width;
          case "left":
            return x - reach - width >= 0 && x - reach <= viewport.width;
          case "below":
            return y + reach - 3 >= 0 && y + reach + 15 <= viewport.height;
          case "above":
            return y - reach - 14 >= 0 && y - reach + 4 <= viewport.height;
        }
      };
      const availableSides = sides.filter(sideFits);
      for (const offset of offsets) {
        if (placed) break;
        for (const side of availableSides) {
          if (work) work.candidates++;
          const sx =
            x +
            (side === "right"
              ? r + 6 + distance
              : side === "left"
                ? -r - 6 - distance
                : offset);
          const sy =
            y +
            (side === "below"
              ? r + 6 + distance
              : side === "above"
                ? -r - 6 - distance
                : offset);
          const anchor: LabelAnchor =
            side === "right" ? "start" : side === "left" ? "end" : "middle";
          const baseline: LabelBaseline =
            side === "below"
              ? "hanging"
              : side === "above"
                ? "auto"
                : "central";
          const minX =
            anchor === "start"
              ? sx
              : anchor === "end"
                ? sx - width
                : sx - width / 2;
          const minY =
            baseline === "hanging"
              ? sy - 3
              : baseline === "auto"
                ? sy - 14
                : sy - 8;
          const box = {
            minX,
            maxX: minX + width,
            minY,
            maxY: minY + (baseline === "central" ? 16 : 18),
          };
          if (
            viewport &&
            (box.minX < 0 ||
              box.minY < 0 ||
              box.maxX > viewport.width ||
              box.maxY > viewport.height)
          )
            continue;
          const dx = Math.max(box.minX - x, 0, x - box.maxX);
          const dy = Math.max(box.minY - y, 0, y - box.maxY);
          if (Math.hypot(dx, dy) > r + 192) continue;
          if (
            obstacles.some((obstacle) => boxesOverlap(obstacle, box)) ||
            hits(box, node.id)
          )
            continue;
          const label = {
            id: node.id,
            text,
            box,
            x: (sx - view.x) / scale,
            y: (sy - view.y) / scale,
            anchor,
            baseline,
          };
          labels.push(label);
          for (let y = row(box.minY); y <= row(box.maxY); y++) {
            const entries = labelRows.get(y) ?? [];
            entries.push(label);
            labelRows.set(y, entries);
          }
          placed = true;
          break;
        }
      }
    }
  }
  return labels;
}

export type RelationshipPath = {
  edge: GraphEdge;
  d: string;
  x: number;
  y: number;
  bounds: LabelBox;
  points?: { x: number; y: number }[];
};

export const directedEdgeId = (edge: GraphEdge) =>
  edge.relationship?.name ?? edge.id!;
export const directedEdgeLabel = (edge: GraphEdge) =>
  edge.relationship?.label ?? edge.label!;
export const isDirectedEdge = (edge: GraphEdge) =>
  edge.type === "relationship" ||
  edge.type === "class-link" ||
  edge.type === "property" ||
  edge.type === "mapping";
const edgeIdentity = (edge: GraphEdge) =>
  isDirectedEdge(edge)
    ? directedEdgeId(edge)
    : JSON.stringify([edge.type, ...[edge.from, edge.to].sort()]);

// Canonical pair order keeps opposite directions on distinct, stable lanes.
export function relationshipPaths(
  layout: Pick<GraphLayout, "nodes">,
  edges: GraphEdge[],
): RelationshipPath[] {
  if (!edges.some(isDirectedEdge)) return [];
  const nodes = new Map(layout.nodes.map((node) => [node.id, node]));
  const groups = new Map<string, GraphEdge[]>();
  for (const edge of edges) {
    const key = JSON.stringify([edge.from, edge.to].sort());
    const group = groups.get(key) ?? [];
    group.push(edge);
    groups.set(key, group);
  }
  const paths: RelationshipPath[] = [];
  for (const group of groups.values()) {
    if (!group.some(isDirectedEdge)) continue;
    group.sort((a, b) => (edgeIdentity(a) < edgeIdentity(b) ? -1 : 1));
    const width =
      group.length > 1
        ? group.reduce(
            (max, item) =>
              Math.max(
                max,
                isDirectedEdge(item)
                  ? [...fitLabel(directedEdgeLabel(item))].length * 12 + 4
                  : 0,
              ),
            0,
          )
        : 0;
    group.forEach((edge, index) => {
      const from = nodes.get(edge.from)!;
      const to = nodes.get(edge.to)!;
      let start: { x: number; y: number };
      let end: { x: number; y: number };
      let controls: { x: number; y: number }[];
      let x: number;
      let y: number;
      let d: string;
      if (from === to) {
        // Cubic midpoints move by three quarters of the control separation.
        const reach = from.r + 40 + index * 28;
        const startOffset = (from.r + 2) / Math.SQRT2;
        const endOffset = (from.r + 3) / Math.SQRT2;
        start = { x: from.x + startOffset, y: from.y - startOffset };
        end = { x: from.x - endOffset, y: from.y - endOffset };
        controls = [
          { x: from.x + reach, y: from.y - reach },
          { x: from.x - reach, y: from.y - reach },
        ];
        x = (start.x + end.x) * 0.125 + from.x * 0.75;
        y = (start.y + end.y) * 0.125 + controls[0].y * 0.75;
        d = `M ${start.x} ${start.y} C ${controls[0].x} ${controls[0].y} ${controls[1].x} ${controls[1].y} ${end.x} ${end.y}`;
      } else {
        const dx = to.x - from.x;
        const dy = to.y - from.y;
        const length = Math.hypot(dx, dy);
        // At unit zoom, separate the label boxes along at least one axis.
        // At smaller zoom the existing screen-space culler remains authoritative.
        const normalX = Math.abs(dy / length);
        const normalY = Math.abs(dx / length);
        const spacing =
          2 *
          Math.min(
            normalX ? width / normalX : Infinity,
            normalY ? 20 / normalY : Infinity,
          );
        const lane = (Math.floor(index / 2) + 0.5) * (index % 2 === 0 ? -1 : 1);
        const offset =
          group.length === 1
            ? 0
            : lane * spacing * (edge.from < edge.to ? 1 : -1);
        const control = {
          x: (from.x + to.x) / 2 - (dy / length) * offset,
          y: (from.y + to.y) / 2 + (dx / length) * offset,
        };
        const startLength = Math.hypot(control.x - from.x, control.y - from.y);
        const endLength = Math.hypot(control.x - to.x, control.y - to.y);
        start = {
          x: from.x + ((control.x - from.x) / startLength) * (from.r + 2),
          y: from.y + ((control.y - from.y) / startLength) * (from.r + 2),
        };
        end = {
          x: to.x + ((control.x - to.x) / endLength) * (to.r + 3),
          y: to.y + ((control.y - to.y) / endLength) * (to.r + 3),
        };
        controls = [control];
        x =
          group.length === 1
            ? (start.x + end.x) / 2
            : start.x * 0.25 + control.x * 0.5 + end.x * 0.25;
        y =
          group.length === 1
            ? (start.y + end.y) / 2
            : start.y * 0.25 + control.y * 0.5 + end.y * 0.25;
        d =
          group.length === 1
            ? `M ${start.x} ${start.y} L ${end.x} ${end.y}`
            : `M ${start.x} ${start.y} Q ${control.x} ${control.y} ${end.x} ${end.y}`;
      }
      const points = [start, ...controls, end];
      paths.push({
        edge,
        d,
        x,
        y,
        points: from !== to && group.length === 1 ? [start, end] : points,
        bounds: {
          minX: Math.min(...points.map((p) => p.x)) - 4,
          minY: Math.min(...points.map((p) => p.y)) - 4,
          maxX: Math.max(...points.map((p) => p.x)) + 4,
          maxY: Math.max(...points.map((p) => p.y)) + 4,
        },
      });
    });
  }
  return paths;
}

type Point = { x: number; y: number };

function pointBounds(points: Point[]): LabelBox {
  return {
    minX: Math.min(...points.map((point) => point.x)),
    maxX: Math.max(...points.map((point) => point.x)),
    minY: Math.min(...points.map((point) => point.y)),
    maxY: Math.max(...points.map((point) => point.y)),
  };
}

function boxesTouch(a: LabelBox, b: LabelBox): boolean {
  return (
    a.minX <= b.maxX && a.maxX >= b.minX && a.minY <= b.maxY && a.maxY >= b.minY
  );
}

export const RELATIONSHIP_LABEL_CANDIDATE_BUDGET = 2000;
export const RELATIONSHIP_CALLOUT_MAX_PX = 160;
export const RELATIONSHIP_CALLOUT_CANDIDATE_BUDGET = 4000;
export const RELATIONSHIP_CALLOUT_FRAME_BUDGET =
  3 * RELATIONSHIP_CALLOUT_CANDIDATE_BUDGET;
export const NODE_LABEL_REPAIR_CANDIDATE_BUDGET = 4000;
// Eight relationships leave at least 100 candidates each from the 800 new-label
// quota. Cap all directed edges at twice that to bound prior-label obstacles.
const UNSELECTED_RESERVATION_RELATIONSHIP_LIMIT = 8;
const UNSELECTED_RESERVATION_DIRECTED_LIMIT =
  2 * UNSELECTED_RESERVATION_RELATIONSHIP_LIMIT;

function curvePoints(path: RelationshipPath): Point[] {
  if (path.points) return path.points;
  const numbers =
    path.d.match(/-?\d+(?:\.\d+)?(?:e[+-]?\d+)?/gi)?.map(Number) ?? [];
  if (numbers.length < 4) return [{ x: path.x, y: path.y }];
  const points: Point[] = [];
  for (let i = 0; i + 1 < numbers.length; i += 2)
    points.push({ x: numbers[i], y: numbers[i + 1] });
  return points;
}

function curvePoint(points: Point[], t: number): Point {
  const u = 1 - t;
  if (points.length === 1) return points[0];
  if (points.length === 2)
    return {
      x: u * points[0].x + t * points[1].x,
      y: u * points[0].y + t * points[1].y,
    };
  if (points.length === 3)
    return {
      x: u * u * points[0].x + 2 * u * t * points[1].x + t * t * points[2].x,
      y: u * u * points[0].y + 2 * u * t * points[1].y + t * t * points[2].y,
    };
  return {
    x:
      u ** 3 * points[0].x +
      3 * u * u * t * points[1].x +
      3 * u * t * t * points[2].x +
      t ** 3 * points[3].x,
    y:
      u ** 3 * points[0].y +
      3 * u * u * t * points[1].y +
      3 * u * t * t * points[2].y +
      t ** 3 * points[3].y,
  };
}

// Paths are stable across pan/zoom; keep their layout-space samples weakly held.
type CurveShape = { key: string; controls: Point[]; samples?: Point[] };
const curveSampleCache = new WeakMap<RelationshipPath, CurveShape>();
function sampledCurve(path: RelationshipPath): CurveShape {
  const controls = curvePoints(path);
  const key = controls.map((point) => `${point.x},${point.y}`).join("|");
  const cached = curveSampleCache.get(path);
  if (cached?.key === key) return cached;
  const shape: CurveShape = { key, controls };
  curveSampleCache.set(path, shape);
  return shape;
}
function curveSamples(shape: CurveShape): Point[] {
  if (!shape.samples) {
    const steps = shape.controls.length <= 2 ? 1 : 128;
    shape.samples = Array.from({ length: steps + 1 }, (_, i) =>
      curvePoint(shape.controls, i / steps),
    );
  }
  return shape.samples;
}

function segmentDistance(point: Point, a: Point, b: Point): number {
  const dx = b.x - a.x,
    dy = b.y - a.y;
  const lengthSquared = dx * dx + dy * dy;
  const t = lengthSquared
    ? Math.max(
        0,
        Math.min(
          1,
          ((point.x - a.x) * dx + (point.y - a.y) * dy) / lengthSquared,
        ),
      )
    : 0;
  return Math.hypot(point.x - (a.x + t * dx), point.y - (a.y + t * dy));
}

function closestCurveParameter(
  point: Point,
  points: Point[],
): { t: number; distance: number } {
  let best = Infinity;
  let parameter = 0;
  for (let i = 1; i < points.length; i++) {
    const a = points[i - 1],
      b = points[i];
    const dx = b.x - a.x,
      dy = b.y - a.y;
    const squared = dx * dx + dy * dy;
    const fraction = squared
      ? Math.max(
          0,
          Math.min(1, ((point.x - a.x) * dx + (point.y - a.y) * dy) / squared),
        )
      : 0;
    const candidate = Math.hypot(
      point.x - a.x - fraction * dx,
      point.y - a.y - fraction * dy,
    );
    if (candidate < best) {
      best = candidate;
      parameter = (i - 1 + fraction) / (points.length - 1);
    }
  }
  return { t: parameter, distance: best };
}

function segmentHitsBox(a: Point, b: Point, box: LabelBox): boolean {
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

function curveSamplesOnScreen(
  samples: Point[],
  viewport: { width: number; height: number },
): boolean {
  const canvas = {
    minX: 0,
    maxX: viewport.width,
    minY: 0,
    maxY: viewport.height,
  };
  return samples.some(
    (point, index) =>
      index > 0 && segmentHitsBox(samples[index - 1], point, canvas),
  );
}

type BoundaryCuts = { xs: number[]; ys: number[] };

function obstacleCuts(
  boxes: LabelBox[],
  width: number,
  viewport: { width: number; height: number },
): BoundaryCuts {
  const xs = [width / 2, viewport.width - width / 2];
  const ys = [8, viewport.height - 8];
  for (const box of boxes) {
    xs.push(box.minX - width / 2, box.maxX + width / 2);
    ys.push(box.minY - 8, box.maxY + 8);
  }
  return { xs, ys };
}

// Sample intervals at obstacle boundaries as well as at regular screen steps,
// so a narrow clear interval is not lost between two samples.
function boundaryCurveSamples(
  points: Point[],
  { xs, ys }: BoundaryCuts,
): number[] {
  const cuts = [0, 1];
  for (let i = 1; i < points.length; i++) {
    const a = points[i - 1],
      b = points[i];
    for (const [start, end, bounds] of [
      [a.x, b.x, xs],
      [a.y, b.y, ys],
    ] as [number, number, number[]][]) {
      if (start === end) continue;
      for (const boundary of bounds) {
        const ratio = (boundary - start) / (end - start);
        if (ratio > 0 && ratio < 1)
          cuts.push((i - 1 + ratio) / (points.length - 1));
      }
    }
  }
  cuts.sort((a, b) => a - b);
  return cuts.flatMap((cut, i) => (i ? [(cut + cuts[i - 1]) / 2, cut] : [cut]));
}

function boundaryNormalOffsets(
  point: Point,
  normal: Point,
  { xs, ys }: BoundaryCuts,
): number[] {
  const cuts = [-20, 0, 20];
  for (const [start, direction, bounds] of [
    [point.x, normal.x, xs],
    [point.y, normal.y, ys],
  ] as [number, number, number[]][]) {
    if (!direction) continue;
    for (const bound of bounds) {
      const offset = (bound - start) / direction;
      if (offset > -20 && offset < 20) cuts.push(offset);
    }
  }
  cuts.sort((a, b) => a - b);
  const candidates = cuts.flatMap((cut, i) =>
    i ? [(cut + cuts[i - 1]) / 2, cut] : [cut],
  );
  return candidates.sort((a, b) => Math.abs(a) - Math.abs(b));
}

// Cull edge labels against the supplied node labels and overlays. Selected
// edges may be reserved first; culled text remains in the title and list.
export function cullRelationshipLabels(
  paths: RelationshipPath[],
  layout: GraphLayout,
  view: View,
  nodeLabels: VisibleGraphLabel[],
  viewport: { width: number; height: number },
  obstacles: LabelBox[],
  edges: GraphEdge[] = [],
  work?: {
    candidates: number;
    start?: number;
    reserved?: VisibleGraphLabel[];
    onlyId?: string;
    blockerLeaders?: { start: Point; end: Point }[];
    excludedCalloutIds?: ReadonlySet<string>;
  },
  previous: VisibleGraphLabel[] = [],
  selectedId: string | null = null,
  reservePriorityOnly = false,
): VisibleGraphLabel[] {
  let candidates = Math.max(
    0,
    Math.min(RELATIONSHIP_LABEL_CANDIDATE_BUDGET, work?.start ?? 0),
  );
  if (work) work.candidates = candidates;
  const start = candidates;
  if (!paths.some((path) => isDirectedEdge(path.edge))) return [];
  const labels: VisibleGraphLabel[] = [];
  const occupied = [...obstacles, ...nodeLabels.map((label) => label.box)];
  const leaders: { start: Point; end: Point }[] = [
    ...(work?.blockerLeaders ?? []),
  ];
  const pairKey = (edge: GraphEdge) =>
    JSON.stringify([edge.from, edge.to].sort());
  const pairs = new Map<string, Set<string>>();
  for (const { edge } of paths) {
    const key = pairKey(edge);
    const ids = pairs.get(key) ?? new Set<string>();
    ids.add(edgeIdentity(edge));
    pairs.set(key, ids);
  }
  const screen = (point: Point): Point => ({
    x: point.x * view.scale + view.x,
    y: point.y * view.scale + view.y,
  });
  const circles = layout.nodes.map((node) => ({
    ...screen(node),
    r: node.r * view.scale,
  }));
  type ScreenCurve = {
    edge: GraphEdge;
    controls: Point[];
    bounds: LabelBox;
    getPoints: () => Point[];
  };
  const curveByEdge = new Map<GraphEdge, ScreenCurve>();
  const getCurve = (path: RelationshipPath): ScreenCurve => {
    let curve = curveByEdge.get(path.edge);
    if (curve) return curve;
    const shape = sampledCurve(path);
    let points: Point[] | undefined;
    curve = {
      edge: path.edge,
      controls: shape.controls,
      bounds: pointBounds(shape.controls.map(screen)),
      getPoints: () => (points ??= curveSamples(shape).map(screen)),
    };
    curveByEdge.set(path.edge, curve);
    return curve;
  };
  let allCurves: ScreenCurve[] | undefined;
  const getAllCurves = () => {
    if (allCurves) return allCurves;
    allCurves = paths.map(getCurve);
    const nodesById = new Map(layout.nodes.map((node) => [node.id, node]));
    for (const edge of edges) {
      if (curveByEdge.has(edge)) continue;
      const from = nodesById.get(edge.from),
        to = nodesById.get(edge.to);
      if (from && to) {
        const points = [screen(from), screen(to)];
        allCurves.push({
          edge,
          controls: [from, to],
          bounds: pointBounds(points),
          getPoints: () => points,
        });
      }
    }
    return allCurves;
  };
  const distance = (point: Point, points: Point[]) => {
    let nearest = Infinity;
    for (let i = 1; i < points.length; i++)
      nearest = Math.min(
        nearest,
        segmentDistance(point, points[i - 1], points[i]),
      );
    return nearest;
  };
  // Keep true history ahead of placements first reserved in this frame.
  const reservedById = new Map(
    (work?.reserved ?? []).map((label) => [label.id, label]),
  );
  const excludedCallouts = new Set([
    ...previous.filter((label) => label.callout).map((label) => label.id),
    ...(work?.excludedCalloutIds ?? []),
  ]);
  const inlineHistory = previous.filter((label) => !label.callout);
  const historyIds = new Set(inlineHistory.map((label) => label.id));
  const placements = [
    ...inlineHistory.map((label) => reservedById.get(label.id) ?? label),
    ...(work?.reserved ?? []).filter((label) => !historyIds.has(label.id)),
  ];
  const previousById = new Map(placements.map((label) => [label.id, label]));
  const previousOrder = new Map(
    placements.map((label, index) => [label.id, index]),
  );
  const wasVisible = (edge: GraphEdge) =>
    isDirectedEdge(edge) && previousById.has(directedEdgeId(edge));
  const wasInHistory = (edge: GraphEdge) =>
    isDirectedEdge(edge) && historyIds.has(directedEdgeId(edge));
  const reservedHistory = (edge: GraphEdge) =>
    selectedId !== null &&
    wasInHistory(edge) &&
    reservedById.has(directedEdgeId(edge));
  const isIncident = (edge: GraphEdge) =>
    selectedId !== null &&
    edge.type === "relationship" &&
    (edge.from === selectedId || edge.to === selectedId);
  // Selected relationships precede dimmed labels, even their saved positions.
  // Within each group, stability is best-effort under the reserved half-budget.
  const ordered = paths
    .filter(
      (path) =>
        (!work?.onlyId ||
          (isDirectedEdge(path.edge) &&
            directedEdgeId(path.edge) === work.onlyId)) &&
        (!isDirectedEdge(path.edge) ||
          !excludedCallouts.has(directedEdgeId(path.edge))),
    )
    .sort(
      (a, b) =>
        Number(wasVisible(b.edge)) - Number(wasVisible(a.edge)) ||
        Number(wasInHistory(b.edge)) - Number(wasInHistory(a.edge)) ||
        Number(reservedHistory(b.edge)) - Number(reservedHistory(a.edge)) ||
        (wasVisible(a.edge) && wasVisible(b.edge)
          ? previousOrder.get(directedEdgeId(a.edge))! -
            previousOrder.get(directedEdgeId(b.edge))!
          : 0) ||
        Number(b.edge.type === "relationship") -
          Number(a.edge.type === "relationship"),
    );
  const relationshipCount = ordered.filter(
    (item) => item.edge.type === "relationship",
  ).length;
  const previousCount = ordered.filter((item) => wasVisible(item.edge)).length;
  const incidentPreviousCount = ordered.filter(
    (item) => isIncident(item.edge) && wasVisible(item.edge),
  ).length;
  const newLabelBudget = Math.max(
    8,
    Math.min(256, Math.floor(800 / Math.max(1, relationshipCount))),
  );
  const reserveLimit = RELATIONSHIP_LABEL_CANDIDATE_BUDGET / 2;
  const previousQuota = Math.floor(
    (RELATIONSHIP_LABEL_CANDIDATE_BUDGET - candidates) / 2,
  );
  const previousLimit = candidates + previousQuota;
  const previousLabelBudget = Math.max(
    1,
    Math.min(256, Math.floor(previousQuota / Math.max(1, previousCount))),
  );
  const incidentPreviousLabelBudget = Math.max(
    1,
    Math.min(
      256,
      Math.floor(reserveLimit / Math.max(1, incidentPreviousCount)),
    ),
  );
  const attempted = new Set<string>();
  const retained = new Set<string>();
  function* placementPasses() {
    for (const incident of selectedId === null ? [false] : [true, false]) {
      if (previousCount) {
        for (const path of ordered)
          if (
            isIncident(path.edge) === incident &&
            wasVisible(path.edge) &&
            (!reservePriorityOnly ||
              selectedId === null ||
              incident ||
              path.edge.type === "relationship")
          )
            yield { path, initial: true };
        for (const path of ordered)
          if (
            isIncident(path.edge) === incident &&
            wasVisible(path.edge) &&
            (!reservePriorityOnly ||
              selectedId === null ||
              incident ||
              path.edge.type === "relationship")
          )
            yield { path, initial: false };
      }
      for (const path of ordered)
        if (
          isIncident(path.edge) === incident &&
          !wasVisible(path.edge) &&
          (!reservePriorityOnly ||
            incident ||
            (selectedId === null && path.edge.type === "relationship"))
        )
          yield { path, initial: false };
    }
  }
  for (const { path, initial } of placementPasses()) {
    if (!isDirectedEdge(path.edge)) continue;
    const id = directedEdgeId(path.edge);
    const prior = previousById.get(id);
    if (prior && !initial && (!attempted.has(id) || retained.has(id))) continue;
    // The reservation uses at most half the frame; final prior retries get
    // half of what remains. Check all unrelated prior positions before new
    // unrelated labels, even if selected edges used that retry quota.
    const phaseLimit = reservePriorityOnly
      ? reserveLimit
      : prior &&
          !isIncident(path.edge) &&
          !(initial && (selectedId !== null || start > 0))
        ? previousLimit
        : RELATIONSHIP_LABEL_CANDIDATE_BUDGET;
    if (candidates >= phaseLimit) {
      if (prior) continue;
      break;
    }
    const labelBudget = prior
      ? isIncident(path.edge)
        ? incidentPreviousLabelBudget
        : previousLabelBudget
      : newLabelBudget;
    let labelCandidates = prior && !initial ? 1 : 0;
    const text = fitLabel(directedEdgeLabel(path.edge));
    const width = edgeLabelWidth(text);
    const paired =
      path.edge.type === "relationship" &&
      (pairs.get(pairKey(path.edge))?.size ?? 0) > 1;
    if (prior && initial) {
      attempted.add(id);
      candidates++;
      labelCandidates++;
      if (work) work.candidates = candidates;
      const position = screen(prior);
      const box = {
        minX: position.x - width / 2,
        maxX: position.x + width / 2,
        minY: position.y - 8,
        maxY: position.y + 8,
      };
      const clear =
        Number.isFinite(position.x) &&
        Number.isFinite(position.y) &&
        box.minX >= 0 &&
        box.minY >= 0 &&
        box.maxX <= viewport.width &&
        box.maxY <= viewport.height &&
        !occupied.some((other) => boxesOverlap(other, box)) &&
        !leaders.some((leader) =>
          segmentHitsBox(leader.start, leader.end, box),
        ) &&
        !circles.some((node) => {
          const dx = Math.max(box.minX - node.x, 0, node.x - box.maxX);
          const dy = Math.max(box.minY - node.y, 0, node.y - box.maxY);
          return dx * dx + dy * dy < node.r * node.r;
        });
      if (clear) {
        const curve = getCurve(path);
        let t =
          typeof prior.curveT === "number" &&
          prior.curveT >= 0 &&
          prior.curveT <= 1
            ? prior.curveT
            : closestCurveParameter(position, curve.getPoints()).t;
        let point = screen(curvePoint(curve.controls, t));
        let own = Math.hypot(position.x - point.x, position.y - point.y);
        if (own > 1e-7) {
          const closest = closestCurveParameter(position, curve.getPoints());
          const alternate = screen(curvePoint(curve.controls, closest.t));
          const distanceToAlternate = Math.hypot(
            position.x - alternate.x,
            position.y - alternate.y,
          );
          if (distanceToAlternate < own) {
            t = closest.t;
            point = alternate;
            own = distanceToAlternate;
          }
        }
        const search = {
          minX: position.x - own - 0.05,
          maxX: position.x + own + 0.05,
          minY: position.y - own - 0.05,
          maxY: position.y + own + 0.05,
        };
        const nearerOther =
          own > 1e-7 &&
          getAllCurves().some(
            (other) =>
              other !== curve &&
              boxesTouch(other.bounds, search) &&
              distance(position, other.getPoints()) < own + 0.05,
          );
        const end = {
          x: Math.max(box.minX, Math.min(point.x, box.maxX)),
          y: Math.max(box.minY, Math.min(point.y, box.maxY)),
        };
        const hasLeader = Math.hypot(end.x - point.x, end.y - point.y) > 1;
        const blockedLeader =
          hasLeader &&
          (occupied.some((other) => segmentHitsBox(point, end, other)) ||
            circles.some((node) => segmentDistance(node, point, end) < node.r));
        if (own <= 20 && !nearerOther && !blockedLeader) {
          labels.push({
            id: directedEdgeId(path.edge),
            text,
            box,
            x: prior.x,
            y: prior.y,
            anchor: "middle",
            baseline: "central",
            curveT: t,
            ...(hasLeader
              ? {
                  leader: {
                    x: (point.x - view.x) / view.scale,
                    y: (point.y - view.y) / view.scale,
                    endX: (end.x - view.x) / view.scale,
                    endY: (end.y - view.y) / view.scale,
                  },
                }
              : {}),
          });
          if (hasLeader) leaders.push({ start: point, end });
          occupied.push(box);
          retained.add(id);
        }
      }
      continue;
    }
    if (prior && (candidates >= phaseLimit || labelCandidates >= labelBudget))
      continue;
    if (!paired && path.edge.type !== "relationship") {
      if (candidates >= phaseLimit || labelCandidates >= labelBudget) continue;
      candidates++;
      labelCandidates++;
      if (work) work.candidates = candidates;
      const x = path.x * view.scale + view.x,
        y = path.y * view.scale + view.y;
      const box = {
        minX: x - width / 2,
        maxX: x + width / 2,
        minY: y - 8,
        maxY: y + 8,
      };
      if (
        box.minX < 0 ||
        box.minY < 0 ||
        box.maxX > viewport.width ||
        box.maxY > viewport.height
      )
        continue;
      if (
        occupied.some((other) => boxesOverlap(other, box)) ||
        leaders.some((leader) => segmentHitsBox(leader.start, leader.end, box))
      )
        continue;
      if (
        circles.some((node) => {
          const dx = Math.max(box.minX - node.x, 0, node.x - box.maxX);
          const dy = Math.max(box.minY - node.y, 0, node.y - box.maxY);
          return dx * dx + dy * dy < node.r * node.r;
        })
      )
        continue;
      labels.push({
        id: directedEdgeId(path.edge),
        text,
        box,
        x: path.x,
        y: path.y,
        anchor: "middle",
        baseline: "central",
        curveT: 0.5,
      });
      occupied.push(box);
      continue;
    }
    const curve = getCurve(path);
    const hull = curve.controls.map(screen);
    const margin = 20;
    if (
      Math.max(...hull.map((point) => point.x)) + margin < width / 2 ||
      Math.min(...hull.map((point) => point.x)) - margin >
        viewport.width - width / 2 ||
      Math.max(...hull.map((point) => point.y)) + margin < 8 ||
      Math.min(...hull.map((point) => point.y)) - margin > viewport.height - 8
    )
      continue;
    const corridor = {
      minX: Math.max(0, curve.bounds.minX - margin - width / 2),
      maxX: Math.min(viewport.width, curve.bounds.maxX + margin + width / 2),
      minY: Math.max(0, curve.bounds.minY - margin - 8),
      maxY: Math.min(viewport.height, curve.bounds.maxY + margin + 8),
    };
    const nearbyOccupied = occupied.filter((box) => boxesTouch(box, corridor));
    const nearbyCircles = circles.filter((circle) =>
      boxesTouch(
        {
          minX: circle.x - circle.r,
          maxX: circle.x + circle.r,
          minY: circle.y - circle.r,
          maxY: circle.y + circle.r,
        },
        corridor,
      ),
    );
    // If one occupied region covers the entire possible centre corridor,
    // no position on this curve can produce a clear label.
    const centres = {
      minX: Math.max(width / 2, curve.bounds.minX - margin),
      maxX: Math.min(viewport.width - width / 2, curve.bounds.maxX + margin),
      minY: Math.max(8, curve.bounds.minY - margin),
      maxY: Math.min(viewport.height - 8, curve.bounds.maxY + margin),
    };
    if (
      nearbyOccupied.some(
        (box) =>
          centres.minX > box.minX - width / 2 &&
          centres.maxX < box.maxX + width / 2 &&
          centres.minY > box.minY - 8 &&
          centres.maxY < box.maxY + 8,
      )
    )
      continue;
    if (
      nearbyCircles.some(
        (circle) =>
          Math.hypot(
            Math.max(
              Math.abs(centres.minX - circle.x),
              Math.abs(centres.maxX - circle.x),
            ),
            Math.max(
              Math.abs(centres.minY - circle.y),
              Math.abs(centres.maxY - circle.y),
            ),
          ) < circle.r,
      )
    )
      continue;
    const nearbyLeaders = leaders.filter((leader) =>
      boxesTouch(pointBounds([leader.start, leader.end]), corridor),
    );
    const curveCorridor = {
      minX: corridor.minX - 20,
      maxX: corridor.maxX + 20,
      minY: corridor.minY - 20,
      maxY: corridor.maxY + 20,
    };
    let nearbyCurves: ScreenCurve[] | undefined;
    const otherCurves = () =>
      (nearbyCurves ??= getAllCurves().filter(
        (other) => other !== curve && boxesTouch(other.bounds, curveCorridor),
      ));
    // The same expanded boundaries are used by both curve and normal cuts.
    let cuts: BoundaryCuts | undefined;
    const getCuts = () =>
      (cuts ??= obstacleCuts(
        [
          ...nearbyOccupied,
          ...nearbyCircles.map((circle) => ({
            minX: circle.x - circle.r,
            maxX: circle.x + circle.r,
            minY: circle.y - circle.r,
            maxY: circle.y + circle.r,
          })),
        ],
        width,
        viewport,
      ));
    let boundarySamples: number[] | undefined;
    const moreSamples = () => {
      if (!boundarySamples) {
        const steps = curve.controls.length <= 2 ? 1 : 16;
        const points = Array.from({ length: steps + 1 }, (_, i) =>
          screen(curvePoint(curve.controls, i / steps)),
        );
        boundarySamples = boundaryCurveSamples(points, getCuts()).sort(
          (a, b) => Math.abs(a - 0.5) - Math.abs(b - 0.5) || a - b,
        );
        boundarySamples.push(
          ...Array.from({ length: 19 }, (_, i) => (i + 1) / 20),
        );
      }
      return boundarySamples;
    };
    const derivatives = curve.controls.slice(1).map((point, i) => ({
      x: point.x - curve.controls[i].x,
      y: point.y - curve.controls[i].y,
    }));
    const frames = new Map<number, { point: Point; normal: Point }>();
    const frameAt = (t: number) => {
      let frame = frames.get(t);
      if (frame) return frame;
      const point = screen(curvePoint(curve.controls, t));
      const tangent = derivatives.length
        ? curvePoint(derivatives, t)
        : { x: 0, y: 0 };
      const length = Math.hypot(tangent.x, tangent.y);
      frame = {
        point,
        normal: {
          x: length ? -tangent.y / length : 0,
          y: length ? tangent.x / length : 0,
        },
      };
      frames.set(t, frame);
      return frame;
    };
    const directLimit = Math.min(
      labelBudget,
      Math.max(5, Math.floor(labelBudget * 0.45)),
    );
    const fixedLimit = Math.min(
      labelBudget,
      Math.max(directLimit + 1, Math.floor(labelBudget * 0.8)),
    );
    const charge = (limit: number) => {
      if (candidates >= phaseLimit || labelCandidates >= limit) return false;
      candidates++;
      labelCandidates++;
      if (work) work.candidates = candidates;
      return true;
    };
    const coveredAtEveryOffset = (point: Point, normal: Point) =>
      nearbyOccupied.some((box) => {
        const xRange = Math.abs(normal.x) * 20;
        const yRange = Math.abs(normal.y) * 20;
        return (
          point.x - xRange > box.minX - width / 2 &&
          point.x + xRange < box.maxX + width / 2 &&
          point.y - yRange > box.minY - 8 &&
          point.y + yRange < box.maxY + 8
        );
      });
    const tryCandidate = (
      t: number,
      offset: number,
      limit: number,
    ): boolean => {
      if (!charge(limit)) return false;
      const { point, normal } = frameAt(t);
      const position = {
        x: point.x + normal.x * offset,
        y: point.y + normal.y * offset,
      };
      const box = {
        minX: position.x - width / 2,
        maxX: position.x + width / 2,
        minY: position.y - 8,
        maxY: position.y + 8,
      };
      if (
        box.minX < 0 ||
        box.minY < 0 ||
        box.maxX > viewport.width ||
        box.maxY > viewport.height
      )
        return false;
      if (
        nearbyOccupied.some((other) => boxesOverlap(other, box)) ||
        nearbyLeaders.some((leader) =>
          segmentHitsBox(leader.start, leader.end, box),
        )
      )
        return false;
      if (
        nearbyCircles.some((node) => {
          const xGap = Math.max(box.minX - node.x, 0, node.x - box.maxX);
          const yGap = Math.max(box.minY - node.y, 0, node.y - box.maxY);
          return Math.hypot(xGap, yGap) < node.r;
        })
      )
        return false;
      if (offset) {
        const own = distance(position, curve.getPoints());
        if (
          own > 20 ||
          otherCurves().some((other) => {
            const xGap = Math.max(
              other.bounds.minX - position.x,
              0,
              position.x - other.bounds.maxX,
            );
            const yGap = Math.max(
              other.bounds.minY - position.y,
              0,
              position.y - other.bounds.maxY,
            );
            return (
              Math.hypot(xGap, yGap) < own + 0.05 &&
              distance(position, other.getPoints()) < own + 0.05
            );
          })
        )
          return false;
      }
      const end = {
        x: Math.max(box.minX, Math.min(point.x, box.maxX)),
        y: Math.max(box.minY, Math.min(point.y, box.maxY)),
      };
      const hasLeader = Math.hypot(end.x - point.x, end.y - point.y) > 1;
      if (
        hasLeader &&
        (nearbyOccupied.some((other) => segmentHitsBox(point, end, other)) ||
          nearbyCircles.some(
            (circle) => segmentDistance(circle, point, end) < circle.r,
          ))
      )
        return false;
      labels.push({
        id: directedEdgeId(path.edge),
        text,
        box,
        x: (position.x - view.x) / view.scale,
        y: (position.y - view.y) / view.scale,
        anchor: "middle",
        baseline: "central",
        curveT: t,
        ...(hasLeader
          ? {
              leader: {
                x: (point.x - view.x) / view.scale,
                y: (point.y - view.y) / view.scale,
                endX: (end.x - view.x) / view.scale,
                endY: (end.y - view.y) / view.scale,
              },
            }
          : {}),
      });
      if (hasLeader) leaders.push({ start: point, end });
      occupied.push(box);
      return true;
    };
    // Probe near both endpoints as well as the middle of a crowded curve.
    const endpointSamples = [5 / 32, 15 / 64, 1 / 5, 1 / 4, 1 / 10];
    const preferred = [
      0.5,
      0.35,
      0.65,
      ...endpointSamples,
      ...endpointSamples.map((t) => 1 - t),
    ];
    function* samplePositions() {
      yield* preferred;
      yield* moreSamples();
    }
    let placed = preferred.some((t) => tryCandidate(t, 0, directLimit));
    if (!placed && labelCandidates < directLimit) {
      for (const t of moreSamples()) {
        if (tryCandidate(t, 0, directLimit)) {
          placed = true;
          break;
        }
        if (labelCandidates >= directLimit || candidates >= phaseLimit) break;
      }
    }
    if (!placed) {
      for (const t of samplePositions()) {
        const { point, normal } = frameAt(t);
        if (coveredAtEveryOffset(point, normal)) {
          charge(fixedLimit);
          if (labelCandidates >= fixedLimit || candidates >= phaseLimit) break;
          continue;
        }
        for (const offset of [
          2, -2, 1, -1, 4, -4, 6, -6, 9, -9, 12, -12, 18, -18, 20, -20,
        ]) {
          if (tryCandidate(t, offset, fixedLimit)) {
            placed = true;
            break;
          }
          if (labelCandidates >= fixedLimit || candidates >= phaseLimit) break;
        }
        if (placed || labelCandidates >= fixedLimit || candidates >= phaseLimit)
          break;
      }
    }
    if (!placed) {
      for (const t of samplePositions()) {
        const { point, normal } = frameAt(t);
        if (coveredAtEveryOffset(point, normal)) {
          charge(labelBudget);
          if (labelCandidates >= labelBudget || candidates >= phaseLimit) break;
          continue;
        }
        for (const offset of boundaryNormalOffsets(point, normal, getCuts())) {
          if (tryCandidate(t, offset, labelBudget)) {
            placed = true;
            break;
          }
          if (labelCandidates >= labelBudget || candidates >= phaseLimit) break;
        }
        if (
          placed ||
          labelCandidates >= labelBudget ||
          candidates >= phaseLimit
        )
          break;
      }
    }
    if (candidates >= RELATIONSHIP_LABEL_CANDIDATE_BUDGET) break;
  }
  return labels;
}

export type CalloutSearchAudit = {
  id: string;
  mappedValid: boolean;
  candidates: { x: number; y: number; crossings: number; score: number }[];
  chosen?: { x: number; y: number; crossings: number; score: number };
};

type CalloutWork = {
  candidates: number;
  previous?: VisibleGraphLabel[];
  selectedId?: string | null;
  audit?: CalloutSearchAudit[];
  retryAudit?: CalloutSearchAudit[];
  retries?: number;
  retryAccepted?: boolean;
  onlyMappedId?: string;
  onlyId?: string;
  maxCandidates?: number;
  maxBoundaryCandidates?: number;
  reference?: Point;
  inlineUsed?: number;
  inlineCandidates?: number;
  fallbackFlips?: string[];
  recoveryShares?: Map<string, number>;
  edges?: GraphEdge[];
};

// Retry once without callout history if history prevents a complete placement.
// Each search and the one-candidate restoration checks have separate caps.
export function addRelationshipCallouts(
  paths: RelationshipPath[],
  layout: GraphLayout,
  view: View,
  nodeLabels: VisibleGraphLabel[],
  labels: VisibleGraphLabel[],
  viewport: { width: number; height: number },
  obstacles: LabelBox[],
  work?: CalloutWork,
): VisibleGraphLabel[] {
  const first: CalloutWork = {
    candidates: 0,
    previous: work?.previous,
    selectedId: work?.selectedId,
    audit: work?.audit,
    onlyId: work?.onlyId,
    maxCandidates: work?.maxCandidates,
    maxBoundaryCandidates: work?.maxBoundaryCandidates,
  };
  let result = searchRelationshipCallouts(
    paths,
    layout,
    view,
    nodeLabels,
    labels,
    viewport,
    obstacles,
    first,
  );
  let candidates = first.candidates;
  let recoveryUsed = 0;
  let freshCandidates: VisibleGraphLabel[] = [];
  if (work) {
    work.retries = 0;
    work.retryAccepted = false;
  }
  const hasCalloutHistory = first.previous?.some((label) => label.callout);
  const relationshipIds = new Set(
    hasCalloutHistory
      ? paths
          .filter(
            (path) =>
              path.edge.type === "relationship" &&
              curveSamplesOnScreen(
                curveSamples(sampledCurve(path)).map((point) => ({
                  x: point.x * view.scale + view.x,
                  y: point.y * view.scale + view.y,
                })),
                viewport,
              ),
          )
          .map((path) => directedEdgeId(path.edge))
      : [],
  );
  const count = (items: VisibleGraphLabel[]) =>
    items.filter((label) => relationshipIds.has(label.id)).length;
  if (hasCalloutHistory && count(result) < relationshipIds.size) {
    const retryAudit = work?.retryAudit;
    const retry: CalloutWork = {
      candidates: 0,
      selectedId: first.selectedId,
      maxBoundaryCandidates: work?.maxBoundaryCandidates,
      audit: retryAudit,
    };
    const fresh = searchRelationshipCallouts(
      paths,
      layout,
      view,
      nodeLabels,
      labels,
      viewport,
      obstacles,
      retry,
    );
    candidates += retry.candidates;
    freshCandidates = fresh;
    if (work) work.retries = 1;
    if (count(fresh) > count(result)) {
      result = fresh;
      if (work) work.retryAccepted = true;
      // A successful retry may have moved a still-valid prior box. Restore it
      // when it remains clear against the complete retry result, without
      // sacrificing any of the retry's newly placed labels.
      for (const prior of first.previous ?? []) {
        if (
          !prior.callout ||
          recoveryUsed >= RELATIONSHIP_CALLOUT_CANDIDATE_BUDGET
        )
          continue;
        if (!result.some((label) => label.id === prior.id)) continue;
        const others = result.filter((label) => label.id !== prior.id);
        const check: CalloutWork = {
          candidates: 0,
          previous: [prior],
          onlyMappedId: prior.id,
        };
        const checked = searchRelationshipCallouts(
          paths,
          layout,
          view,
          nodeLabels,
          others,
          viewport,
          obstacles,
          check,
        );
        candidates += check.candidates;
        recoveryUsed += check.candidates;
        const mapped = checked.find((label) => label.id === prior.id);
        if (mapped)
          result = result.map((label) =>
            label.id === prior.id ? mapped : label,
          );
      }
    }
  }
  // A candidate from the fresh retry may still fit without moving any label,
  // even when the complete retry did not improve the number of placements.
  for (const prior of first.previous ?? []) {
    if (!prior.callout || result.some((label) => label.id === prior.id))
      continue;
    const candidate = freshCandidates.find(
      (label) => label.id === prior.id && label.callout,
    );
    if (!candidate || recoveryUsed >= RELATIONSHIP_CALLOUT_CANDIDATE_BUDGET)
      continue;
    const audit: CalloutSearchAudit[] = [];
    const check: CalloutWork = {
      candidates: 0,
      previous: [candidate],
      onlyMappedId: prior.id,
      audit,
    };
    const checked = searchRelationshipCallouts(
      paths,
      layout,
      view,
      nodeLabels,
      result,
      viewport,
      obstacles,
      check,
    );
    candidates += check.candidates;
    recoveryUsed += check.candidates;
    if (audit[0]?.chosen?.crossings === 0) result = checked;
  }
  // Re-search missing prior callouts against the final set of placed labels,
  // using the same bounded allowance as mapped-position recovery.
  const missingPrior = (first.previous ?? []).filter(
    (label) =>
      label.callout &&
      relationshipIds.has(label.id) &&
      !result.some((item) => item.id === label.id),
  );
  for (const [index, prior] of missingPrior.entries()) {
    const allowance = Math.floor(
      (RELATIONSHIP_CALLOUT_CANDIDATE_BUDGET - recoveryUsed) /
        (missingPrior.length - index),
    );
    work?.recoveryShares?.set(prior.id, allowance);
    if (allowance <= 0) break;
    const mappedCheck: CalloutWork = {
      candidates: 0,
      previous: [prior],
      onlyMappedId: prior.id,
    };
    const mapped = searchRelationshipCallouts(
      paths,
      layout,
      view,
      nodeLabels,
      result,
      viewport,
      obstacles,
      mappedCheck,
    );
    candidates += mappedCheck.candidates;
    recoveryUsed += mappedCheck.candidates;
    if (mapped.some((label) => label.id === prior.id)) {
      result = mapped;
      continue;
    }
    const freshShare = Math.max(0, allowance - mappedCheck.candidates);
    work?.recoveryShares?.set(prior.id, freshShare);
    const check: CalloutWork = {
      candidates: 0,
      onlyId: prior.id,
      maxCandidates: freshShare,
      maxBoundaryCandidates: work?.maxBoundaryCandidates,
      reference: prior,
    };
    const checked = searchRelationshipCallouts(
      paths,
      layout,
      view,
      nodeLabels,
      result,
      viewport,
      obstacles,
      check,
    );
    candidates += check.candidates;
    recoveryUsed += check.candidates;
    result = checked;
  }
  // If a prior callout cannot be placed, try the ordinary inline search
  // against all labels and leaders already chosen in this frame.
  let inlineUsed = work?.inlineUsed ?? 0;
  const priorCalloutIds = new Set(
    (first.previous ?? [])
      .filter((label) => label.callout)
      .map((label) => label.id),
  );
  const fallbackPaths = paths
    .filter(
      (path) =>
        path.edge.type === "relationship" &&
        priorCalloutIds.has(directedEdgeId(path.edge)) &&
        relationshipIds.has(directedEdgeId(path.edge)) &&
        !result.some((label) => label.id === directedEdgeId(path.edge)),
    )
    .sort((a, b) => {
      const incident = (path: RelationshipPath) =>
        first.selectedId != null &&
        (path.edge.from === first.selectedId ||
          path.edge.to === first.selectedId);
      return (
        Number(incident(b)) - Number(incident(a)) ||
        directedEdgeId(a.edge).localeCompare(directedEdgeId(b.edge))
      );
    });
  for (const path of fallbackPaths) {
    const blockers = result.flatMap((label) =>
      label.leader
        ? [
            {
              start: {
                x: label.leader.x * view.scale + view.x,
                y: label.leader.y * view.scale + view.y,
              },
              end: {
                x: label.leader.endX * view.scale + view.x,
                y: label.leader.endY * view.scale + view.y,
              },
            },
          ]
        : [],
    );
    const inlineWork = {
      candidates: inlineUsed,
      start: inlineUsed,
      onlyId: directedEdgeId(path.edge),
      blockerLeaders: blockers,
    };
    const fallback = cullRelationshipLabels(
      paths,
      layout,
      view,
      [...nodeLabels, ...result],
      viewport,
      obstacles,
      work?.edges ?? paths.map((item) => item.edge),
      inlineWork,
      [],
      first.selectedId,
    );
    inlineUsed = inlineWork.candidates;
    if (fallback.length) {
      result.push(...fallback);
      work?.fallbackFlips?.push(fallback[0].id);
    }
  }
  if (work) {
    work.candidates = candidates;
    work.inlineCandidates = inlineUsed;
  }
  return result;
}

// Add callouts only after inline and node labels have been placed; never move
// or remove an existing label. Candidate work has a separate hard budget.
const RELATIONSHIP_BOUNDARY_CANDIDATE_BUDGET = 1600;

function searchRelationshipCallouts(
  paths: RelationshipPath[],
  layout: GraphLayout,
  view: View,
  nodeLabels: VisibleGraphLabel[],
  labels: VisibleGraphLabel[],
  viewport: { width: number; height: number },
  obstacles: LabelBox[],
  work?: CalloutWork,
): VisibleGraphLabel[] {
  const regular: CalloutWork = { ...work, candidates: 0 };
  const first = searchRelationshipCalloutsPass(
    paths,
    layout,
    view,
    nodeLabels,
    labels,
    viewport,
    obstacles,
    regular,
    false,
  );
  const totalBudget = work?.onlyMappedId
    ? 1
    : Math.min(
        work?.maxCandidates ?? RELATIONSHIP_CALLOUT_CANDIDATE_BUDGET,
        RELATIONSHIP_CALLOUT_CANDIDATE_BUDGET,
      );
  const remaining = Math.min(
    RELATIONSHIP_BOUNDARY_CANDIDATE_BUDGET,
    Math.max(
      0,
      work?.maxBoundaryCandidates ?? RELATIONSHIP_BOUNDARY_CANDIDATE_BUDGET,
    ),
    Math.max(0, totalBudget - regular.candidates),
  );
  if (work?.onlyMappedId || remaining <= 0) {
    if (work) work.candidates = regular.candidates;
    return first;
  }
  const audit: CalloutSearchAudit[] = [];
  const boundary: CalloutWork = {
    ...work,
    candidates: 0,
    maxCandidates: remaining,
    audit: work?.audit ? audit : undefined,
  };
  const result = searchRelationshipCalloutsPass(
    paths,
    layout,
    view,
    nodeLabels,
    first,
    viewport,
    obstacles,
    boundary,
    true,
  );
  if (work?.audit) {
    for (const entry of audit) {
      const prior = work.audit.find((item) => item.id === entry.id);
      if (prior) {
        prior.mappedValid ||= entry.mappedValid;
        prior.candidates.push(...entry.candidates);
        if (entry.chosen) prior.chosen = entry.chosen;
      } else work.audit.push(entry);
    }
  }
  if (work) work.candidates = regular.candidates + boundary.candidates;
  return result;
}

function searchRelationshipCalloutsPass(
  paths: RelationshipPath[],
  layout: GraphLayout,
  view: View,
  nodeLabels: VisibleGraphLabel[],
  labels: VisibleGraphLabel[],
  viewport: { width: number; height: number },
  obstacles: LabelBox[],
  work: CalloutWork | undefined,
  boundaryOnly: boolean,
): VisibleGraphLabel[] {
  if (work) work.candidates = 0;
  let used = 0;
  const previousCallouts = new Map(
    (work?.previous ?? [])
      .filter((label) => label.callout)
      .map((label) => [label.id, label]),
  );
  const selectedId = work?.selectedId ?? null;
  const result = [...labels];
  const existing = new Set(labels.map((label) => label.id));
  const missing = paths
    .filter(
      (path) =>
        path.edge.type === "relationship" &&
        (!work?.onlyMappedId ||
          directedEdgeId(path.edge) === work.onlyMappedId) &&
        (!work?.onlyId || directedEdgeId(path.edge) === work.onlyId) &&
        !existing.has(directedEdgeId(path.edge)),
    )
    .sort((a, b) => {
      const incident = (path: RelationshipPath) =>
        selectedId !== null &&
        (path.edge.from === selectedId || path.edge.to === selectedId);
      return (
        Number(incident(b)) - Number(incident(a)) ||
        Number(previousCallouts.has(directedEdgeId(b.edge))) -
          Number(previousCallouts.has(directedEdgeId(a.edge))) ||
        (directedEdgeId(a.edge) < directedEdgeId(b.edge)
          ? -1
          : directedEdgeId(a.edge) > directedEdgeId(b.edge)
            ? 1
            : 0)
      );
    });
  const screen = (point: Point): Point => ({
    x: point.x * view.scale + view.x,
    y: point.y * view.scale + view.y,
  });
  const circles = layout.nodes.map((node) => ({
    ...screen(node),
    r: node.r * view.scale,
  }));
  const placedBoxes = [
    ...nodeLabels.map((label) => label.box),
    ...labels.map((label) => label.box),
  ];
  const occupied = [...obstacles, ...placedBoxes];
  const leaders = labels.flatMap((label) =>
    label.leader
      ? [
          {
            start: screen(label.leader),
            end: screen({ x: label.leader.endX, y: label.leader.endY }),
          },
        ]
      : [],
  );
  const budget = work?.onlyMappedId
    ? 1
    : Math.min(
        work?.maxCandidates ?? RELATIONSHIP_CALLOUT_CANDIDATE_BUDGET,
        RELATIONSHIP_CALLOUT_CANDIDATE_BUDGET,
      );
  for (let index = 0; index < missing.length && used < budget; index++) {
    const path = missing[index],
      shape = sampledCurve(path),
      samples = curveSamples(shape).map(screen);
    if (!curveSamplesOnScreen(samples, viewport)) continue;
    const text = fitLabel(directedEdgeLabel(path.edge)),
      width = edgeLabelWidth(text);
    const samePair = new Set(
      paths
        .filter(
          (other) =>
            other !== path &&
            other.edge.type === "relationship" &&
            ((other.edge.from === path.edge.from &&
              other.edge.to === path.edge.to) ||
              (other.edge.from === path.edge.to &&
                other.edge.to === path.edge.from)),
        )
        .map((other) => directedEdgeId(other.edge)),
    );
    const prior = previousCallouts.get(directedEdgeId(path.edge));
    const mapped = prior ? screen(prior) : undefined;
    const scoreReference =
      mapped ?? (work?.reference ? screen(work.reference) : undefined);
    const allowance = Math.floor((budget - used) / (missing.length - index));
    if (allowance <= 0) break;
    type Candidate = {
      position: Point;
      point: Point;
      t: number;
      box: LabelBox;
      end: Point;
      crossings: number;
      score: number;
      ordinal: number;
    };
    const candidates: Candidate[] = [];
    const audit: CalloutSearchAudit | undefined = work?.audit
      ? { id: directedEdgeId(path.edge), mappedValid: false, candidates: [] }
      : undefined;
    if (audit) work!.audit!.push(audit);
    let count = 0;
    const evaluate = (position: Point) => {
      if (count >= allowance || used >= budget) return;
      const ordinal = count++;
      used++;
      if (work) work.candidates = used;
      const box = {
        minX: position.x - width / 2,
        maxX: position.x + width / 2,
        minY: position.y - 8,
        maxY: position.y + 8,
      };
      if (
        box.minX < 0 ||
        box.maxX > viewport.width ||
        box.minY < 0 ||
        box.maxY > viewport.height
      )
        return;
      if (
        occupied.some((other) => boxesOverlap(other, box)) ||
        leaders.some((leader) => segmentHitsBox(leader.start, leader.end, box))
      )
        return;
      if (
        circles.some((circle) => {
          const x = Math.max(box.minX - circle.x, 0, circle.x - box.maxX),
            y = Math.max(box.minY - circle.y, 0, circle.y - box.maxY);
          return Math.hypot(x, y) < circle.r;
        })
      )
        return;
      const nearest = closestCurveParameter(position, samples),
        point = screen(curvePoint(shape.controls, nearest.t));
      if (
        point.x < 0 ||
        point.x > viewport.width ||
        point.y < 0 ||
        point.y > viewport.height
      )
        return;
      const distance = Math.hypot(position.x - point.x, position.y - point.y);
      if (distance <= 1 || distance > RELATIONSHIP_CALLOUT_MAX_PX) return;
      const end = {
        x: Math.max(box.minX, Math.min(point.x, box.maxX)),
        y: Math.max(box.minY, Math.min(point.y, box.maxY)),
      };
      if (
        Math.hypot(end.x - point.x, end.y - point.y) <= 1 ||
        circles.some((circle) => segmentDistance(circle, point, end) < circle.r)
      )
        return;
      if (
        result.some(
          (other) =>
            !other.callout &&
            samePair.has(other.id) &&
            segmentHitsBox(point, end, other.box),
        )
      )
        return;
      const crossings = placedBoxes.filter((other) =>
        segmentHitsBox(point, end, other),
      ).length;
      const score = scoreReference
        ? Math.hypot(
            position.x - scoreReference.x,
            position.y - scoreReference.y,
          )
        : distance;
      audit?.candidates.push({
        x: position.x,
        y: position.y,
        crossings,
        score,
      });
      candidates.push({
        position,
        point,
        t: nearest.t,
        box,
        end,
        crossings,
        score,
        ordinal,
      });
    };
    if (!boundaryOnly) {
      if (mapped) {
        evaluate(mapped);
        if (audit) audit.mappedValid = candidates.length > 0;
        if (candidates[0]) {
          if (audit) audit.chosen = audit.candidates[0];
          const found = candidates[0],
            leader = {
              x: (found.point.x - view.x) / view.scale,
              y: (found.point.y - view.y) / view.scale,
              endX: (found.end.x - view.x) / view.scale,
              endY: (found.end.y - view.y) / view.scale,
            };
          result.push({
            id: directedEdgeId(path.edge),
            text,
            box: found.box,
            x: prior!.x,
            y: prior!.y,
            anchor: "middle",
            baseline: "central",
            curveT: found.t,
            callout: true,
            leader,
          });
          occupied.push(found.box);
          placedBoxes.push(found.box);
          leaders.push({ start: found.point, end: found.end });
          continue;
        }
      }
      if (work?.onlyMappedId) continue;
      const bounds = pointBounds(shape.controls.map(screen));
      const originX = bounds.minX - RELATIONSHIP_CALLOUT_MAX_PX,
        originY = bounds.minY - RELATIONSHIP_CALLOUT_MAX_PX;
      const endX = bounds.maxX + RELATIONSHIP_CALLOUT_MAX_PX,
        endY = bounds.maxY + RELATIONSHIP_CALLOUT_MAX_PX;
      const minX = Math.max(width / 2, originX),
        maxX = Math.min(viewport.width - width / 2, endX);
      const minY = Math.max(8, originY),
        maxY = Math.min(viewport.height - 8, endY);
      // When a fresh search has only a few probes, spread them over the visible
      // part of the curve's neighbourhood rather than a mostly offscreen grid.
      const limited = !mapped && allowance <= 64;
      const railAllowance = limited
        ? 0
        : Math.min(640, Math.floor((allowance - count) * 0.35));
      if (minX <= maxX && minY <= maxY && railAllowance >= 8) {
        const horizontalBudget = Math.floor(railAllowance / 4),
          horizontalEnd = count + horizontalBudget;
        const xSpacing = Math.max(
          8,
          Math.ceil(
            (maxX - minX) / Math.max(1, Math.floor(horizontalBudget / 2) - 1),
          ),
        );
        const firstX =
          originX + Math.ceil((minX - originX) / xSpacing) * xSpacing;
        horizontal: for (let x = firstX; x <= maxX; x += xSpacing)
          for (const y of [8, viewport.height - 8]) {
            if (count >= horizontalEnd) break horizontal;
            evaluate({ x, y });
          }
        const verticalBudget = railAllowance - horizontalBudget,
          verticalEnd = count + verticalBudget;
        const ySpacing = Math.max(
          4,
          Math.ceil(
            (maxY - minY) / Math.max(1, Math.floor(verticalBudget / 4) - 1),
          ),
        );
        const firstY =
          originY + Math.ceil((minY - originY) / ySpacing) * ySpacing;
        vertical: for (let y = firstY; y <= maxY; y += ySpacing)
          for (const x of [
            width / 2 + 4,
            width / 2 + 8,
            viewport.width - width / 2 - 4,
            viewport.width - width / 2 - 8,
          ]) {
            if (count >= verticalEnd) break vertical;
            evaluate({ x, y });
          }
      }
      const gridAllowance = limited
        ? allowance - count
        : Math.max(0, Math.floor(((allowance - count) * 2) / 3));
      if (minX <= maxX && minY <= maxY && gridAllowance > 0) {
        let spacing = 8;
        while (
          (Math.floor((limited ? maxX - minX : endX - originX) / spacing) + 1) *
            (Math.floor((limited ? maxY - minY : endY - originY) / spacing) +
              1) >
          gridAllowance
        )
          spacing++;
        const firstX =
          originX + Math.ceil((minX - originX) / spacing) * spacing;
        const firstY =
          originY + Math.ceil((minY - originY) / spacing) * spacing;
        const gridEnd = count + gridAllowance;
        grid: for (let y = firstY; y <= maxY; y += spacing)
          for (let x = firstX; x <= maxX; x += spacing) {
            if (count >= gridEnd) break grid;
            evaluate({ x, y });
          }
      }
      radial: for (
        let radius = 16;
        radius <= RELATIONSHIP_CALLOUT_MAX_PX;
        radius += 16
      ) {
        for (const t of [0, 0.25, 0.5, 0.75, 0.875, 11 / 12, 1]) {
          const origin = screen(curvePoint(shape.controls, t));
          for (let direction = 0; direction < 8; direction++) {
            if (count >= allowance || used >= budget) break radial;
            const angle = (direction * Math.PI) / 4;
            evaluate({
              x: origin.x + radius * Math.cos(angle),
              y: origin.y + radius * Math.sin(angle),
            });
          }
        }
      }
    } else {
      // A regular grid can jump over a narrow clear strip between labels. If
      // it found nothing, probe just outside occupied horizontal boundaries at
      // sampled curve positions, using only this edge's remaining allowance.
      if (count < allowance && used < budget) {
        const xs = Array.from(
          { length: 17 },
          (_, index) => screen(curvePoint(shape.controls, index / 16)).x,
        );
        const ys = [
          ...new Set(
            occupied.flatMap((box) => [box.minY - 8.5, box.maxY + 8.5]),
          ),
        ];
        const midpointY = screen(curvePoint(shape.controls, 0.5)).y;
        ys.sort((a, b) => Math.abs(a - midpointY) - Math.abs(b - midpointY));
        boundary: for (const y of ys) {
          for (const x of xs) {
            if (count >= allowance || used >= budget) break boundary;
            evaluate({ x, y });
          }
        }
      }
    }
    candidates.sort(
      (a, b) =>
        a.crossings - b.crossings || a.score - b.score || a.ordinal - b.ordinal,
    );
    const found = candidates[0];
    if (found && audit)
      audit.chosen = {
        x: found.position.x,
        y: found.position.y,
        crossings: found.crossings,
        score: found.score,
      };
    if (!found) continue;
    const leader = {
      x: (found.point.x - view.x) / view.scale,
      y: (found.point.y - view.y) / view.scale,
      endX: (found.end.x - view.x) / view.scale,
      endY: (found.end.y - view.y) / view.scale,
    };
    result.push({
      id: directedEdgeId(path.edge),
      text,
      box: found.box,
      x: (found.position.x - view.x) / view.scale,
      y: (found.position.y - view.y) / view.scale,
      anchor: "middle",
      baseline: "central",
      curveT: found.t,
      callout: true,
      leader,
    });
    occupied.push(found.box);
    placedBoxes.push(found.box);
    leaders.push({ start: found.point, end: found.end });
  }
  return result;
}

// Repair only misleading displaced labels after every other label is placed.
// If no safe alternative fits, preserve the original label and its H1 leader.
export function repairSelectedNodeLabels(
  layout: GraphLayout,
  view: View,
  selectedId: string | null,
  nodeLabels: VisibleGraphLabel[],
  edgeLabels: VisibleGraphLabel[],
  viewport: { width: number; height: number },
  obstacles: LabelBox[],
  work?: { candidates: number },
): VisibleGraphLabel[] {
  if (work) work.candidates = 0;
  if (selectedId === null) return [...nodeLabels];
  let used = 0;
  const result = [...nodeLabels];
  const screen = (point: Point): Point => ({
    x: point.x * view.scale + view.x,
    y: point.y * view.scale + view.y,
  });
  const circles = layout.nodes.map((node) => ({
    id: node.id,
    ...screen(node),
    r: node.r * view.scale,
  }));
  const gap = (box: LabelBox, circle: { x: number; y: number; r: number }) => {
    const dx = Math.max(box.minX - circle.x, 0, circle.x - box.maxX),
      dy = Math.max(box.minY - circle.y, 0, circle.y - box.maxY);
    return Math.hypot(dx, dy) - circle.r;
  };
  const ownerOf = (id: string) => layout.nodes.find((node) => node.id === id)!;
  const misleading = (label: VisibleGraphLabel) => {
    const owner = circles.find((circle) => circle.id === label.id)!;
    const own = gap(label.box, owner);
    return (
      own > 8 &&
      circles.some(
        (other) => other.id !== owner.id && gap(label.box, other) < own - 1e-6,
      )
    );
  };
  const pending = nodeLabels
    .filter(misleading)
    .sort((a, b) => (a.id < b.id ? -1 : a.id > b.id ? 1 : 0));
  for (let index = 0; index < pending.length; index++) {
    const current = pending[index],
      position = result.findIndex((label) => label.id === current.id);
    const owner = ownerOf(current.id),
      center = screen(owner),
      r = owner.r * view.scale,
      width = current.box.maxX - current.box.minX;
    const otherLabels = result.filter((label) => label.id !== current.id);
    const occupied = [
      ...obstacles,
      ...otherLabels.map((label) => label.box),
      ...edgeLabels.map((label) => label.box),
    ];
    const lines = [
      ...edgeLabels.flatMap((label) =>
        label.leader
          ? [
              {
                start: screen(label.leader),
                end: screen({ x: label.leader.endX, y: label.leader.endY }),
              },
            ]
          : [],
      ),
      ...otherLabels.flatMap((label) => {
        const line = nodeLabelLeader(ownerOf(label.id), label, view);
        return line
          ? [
              {
                start: screen(line),
                end: screen({ x: line.endX, y: line.endY }),
              },
            ]
          : [];
      }),
    ];
    const allowance = Math.floor(
      (NODE_LABEL_REPAIR_CANDIDATE_BUDGET - used) / (pending.length - index),
    );
    let tested = 0,
      best: VisibleGraphLabel | undefined,
      bestGap = Infinity;
    const offsets = [
      0,
      ...Array.from({ length: 11 }, (_, i) => [
        (i + 1) * 16,
        -(i + 1) * 16,
      ]).flat(),
    ];
    search: for (const distance of Array.from(
      { length: 10 },
      (_, i) => i * 20,
    )) {
      for (const offset of offsets)
        for (const side of ["right", "left", "below", "above"] as const) {
          if (tested >= allowance || used >= NODE_LABEL_REPAIR_CANDIDATE_BUDGET)
            break search;
          tested++;
          used++;
          if (work) work.candidates = used;
          const sx =
            center.x +
            (side === "right"
              ? r + 6 + distance
              : side === "left"
                ? -r - 6 - distance
                : offset);
          const sy =
            center.y +
            (side === "below"
              ? r + 6 + distance
              : side === "above"
                ? -r - 6 - distance
                : offset);
          const anchor: LabelAnchor =
            side === "right" ? "start" : side === "left" ? "end" : "middle";
          const baseline: LabelBaseline =
            side === "below"
              ? "hanging"
              : side === "above"
                ? "auto"
                : "central";
          const minX =
            anchor === "start"
              ? sx
              : anchor === "end"
                ? sx - width
                : sx - width / 2;
          const minY =
            baseline === "hanging"
              ? sy - 3
              : baseline === "auto"
                ? sy - 14
                : sy - 8;
          const box = {
            minX,
            maxX: minX + width,
            minY,
            maxY: minY + (baseline === "central" ? 16 : 18),
          };
          if (
            box.minX < 0 ||
            box.minY < 0 ||
            box.maxX > viewport.width ||
            box.maxY > viewport.height
          )
            continue;
          const own = gap(box, { ...center, r });
          if (
            own < 0 ||
            own > 192 ||
            occupied.some((other) => boxesOverlap(other, box)) ||
            lines.some((line) => segmentHitsBox(line.start, line.end, box))
          )
            continue;
          if (
            circles.some(
              (other) => other.id !== owner.id && gap(box, other) < 0,
            )
          )
            continue;
          if (
            own > 8 &&
            circles.some(
              (other) => other.id !== owner.id && gap(box, other) < own - 1e-6,
            )
          )
            continue;
          if (own >= bestGap) continue;
          best = {
            ...current,
            box,
            x: (sx - view.x) / view.scale,
            y: (sy - view.y) / view.scale,
            anchor,
            baseline,
          };
          bestGap = own;
          if (own <= 8) break search;
        }
    }
    if (best) result[position] = best;
  }
  return result;
}

// Reserve priority relationship and prior labels before node labels. Both
// edge passes share the same global frame budget.
export function reservePriorityGraphLabels(
  layout: GraphLayout,
  edges: GraphEdge[],
  paths: RelationshipPath[],
  view: View,
  selectedId: string | null,
  viewport: { width: number; height: number },
  obstacles: LabelBox[],
  previous: VisibleGraphLabel[] = [],
  excludedCalloutIds: ReadonlySet<string> = new Set(),
): {
  obstacles: LabelBox[];
  previous: VisibleGraphLabel[];
  reserved: VisibleGraphLabel[];
  used: number;
} {
  if (
    selectedId === null &&
    (paths.filter(({ edge }) => edge.type === "relationship").length >
      UNSELECTED_RESERVATION_RELATIONSHIP_LIMIT ||
      paths.filter(({ edge }) => isDirectedEdge(edge)).length >
        UNSELECTED_RESERVATION_DIRECTED_LIMIT)
  )
    return { obstacles: [], previous, reserved: [], used: 0 };
  const hasPriority = paths.some(
    ({ edge }) =>
      edge.type === "relationship" &&
      (selectedId === null ||
        edge.from === selectedId ||
        edge.to === selectedId),
  );
  if (!hasPriority) return { obstacles: [], previous, reserved: [], used: 0 };
  const work = { candidates: 0, excludedCalloutIds };
  const reserved = cullRelationshipLabels(
    paths,
    layout,
    view,
    [],
    viewport,
    obstacles,
    edges,
    work,
    previous,
    selectedId,
    true,
  );
  const labelObstacles = reserved.flatMap((label) => {
    if (!label.leader) return [label.box];
    const a = {
      x: label.leader.x * view.scale + view.x,
      y: label.leader.y * view.scale + view.y,
    };
    const b = {
      x: label.leader.endX * view.scale + view.x,
      y: label.leader.endY * view.scale + view.y,
    };
    return [
      label.box,
      {
        minX: Math.min(a.x, b.x) - 1,
        minY: Math.min(a.y, b.y) - 1,
        maxX: Math.max(a.x, b.x) + 1,
        maxY: Math.max(a.y, b.y) + 1,
      },
    ];
  });
  const reservedIds = new Set(reserved.map((label) => label.id));
  return {
    obstacles: labelObstacles,
    previous: [
      ...reserved,
      ...previous.filter((label) => !reservedIds.has(label.id)),
    ],
    reserved,
    used: work.candidates,
  };
}

// Allocate each circle an arc sized by its diameter and the gap.
type RingNode = { r: number };

function placeRing(
  ring: RingNode[],
  innerClearance: number,
): { radius: number; angles: number[] } {
  const n = ring.length;
  if (n === 0) return { radius: 0, angles: [] };
  const arcs = ring.map(({ r }) => 2 * r + GAP);
  const total = arcs.reduce((sum, arc) => sum + arc, 0);
  // (a) The chord between neighbours k,k+1 is
  // 2R sin(pi (a_k + a_{k+1}) / (2 total)) and must fit both circles; sizing
  // by the worst pair, not the average, keeps unequal neighbours apart.
  let radius = 0;
  for (let k = 0; k < n; k++) {
    const next = (k + 1) % n;
    const halfAngle = (Math.PI * (arcs[k] + arcs[next])) / (2 * total);
    radius = Math.max(
      radius,
      n > 1 ? (ring[k].r + ring[next].r + GAP) / (2 * Math.sin(halfAngle)) : 0,
    );
  }
  // (b) The arcs must fit the circumference, and the ring must clear what is
  // inside it by its largest radius plus the gap.
  radius = Math.max(
    radius,
    total / (2 * Math.PI),
    innerClearance + Math.max(...ring.map(({ r }) => r)) + GAP,
  );
  const angles = ring.map((_, k) => {
    const before = arcs.slice(0, k).reduce((sum, arc) => sum + arc, 0);
    return -Math.PI / 2 + (2 * Math.PI * (before + arcs[k] / 2)) / total;
  });
  return { radius, angles };
}

// A simulation node: the graph node plus the position d3-force moves around.
type SimNode = GraphNode &
  SimulationNodeDatum & { r: number; x: number; y: number };
type SimLink = SimulationLinkDatum<SimNode>;

// 150 ticks give the links time to shape the layout while bounding main-thread work.
const SIMULATION_TICKS = 150;
const RECOVERY_TICKS = 200;
const RING_SEED = 42;

// Recovery checks circles only; labels are culled at render time.
function hasOverlaps(nodes: SimNode[]): boolean {
  for (let i = 0; i < nodes.length; i++) {
    const a = nodes[i];
    for (let j = i + 1; j < nodes.length; j++) {
      const b = nodes[j];
      const dx = a.x - b.x;
      const dy = a.y - b.y;
      if (dx * dx + dy * dy < (a.r + b.r) ** 2 - 1e-6) return true;
    }
  }
  return false;
}

function ringsInOrder(nodes: SimNode[]): boolean {
  let inner = 0;
  let outer = Infinity;
  for (const node of nodes) {
    const distance = Math.hypot(node.x, node.y);
    if (node.type === "table") inner = Math.max(inner, distance);
    else if (node.type !== "domain") outer = Math.min(outer, distance);
  }
  return inner < outer;
}

// seededRandom is a tiny LCG (the same generator d3-force uses internally),
// so the simulation's jitter does not depend on Math.random.
function seededRandom(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state = (Math.imul(state, 1664525) + 1013904223) >>> 0;
    return state / 4294967296;
  };
}

// The domain sits at the centre, tables on an inner ring, pages
// on an outer ring ordered by the angle of the table they link to first
// (unlinked ones last), so related nodes sit near each other; a force
// simulation then relaxes the layout without breaking the rings.
export function layoutDomainGraph(graph: DomainGraph): GraphLayout {
  const domain = graph.nodes.find((node) => node.type === "domain");
  const tables = graph.nodes.filter((node) => node.type === "table");
  const outerAll = graph.nodes.filter((node) => node.type === "page");

  const domainR = domain ? nodeRadius(domain.degree) : 0;
  const domainReach = domainR;

  const ringNodes = (list: GraphNode[]): RingNode[] =>
    list.map((node) => ({
      r: nodeRadius(node.degree),
    }));

  const innerRing = placeRing(ringNodes(tables), domainReach + GAP);
  let innerR = innerRing.radius;
  const maxInnerR = Math.max(
    0,
    ...tables.map((node) => nodeRadius(node.degree)),
  );

  // Outer nodes ordered by the inner-ring position of the first table they
  // link to; unlinked ones keep their input order at the end.
  const tableIndex = new Map(tables.map((node, i) => [node.id, i] as const));
  const firstTable = new Map<string, number>();
  for (const edge of graph.edges) {
    if (edge.type !== "asset-link") continue;
    for (const from of [edge.from, edge.to]) {
      if (tableIndex.has(from)) continue;
      const other = from === edge.from ? edge.to : edge.from;
      const indexOther = tableIndex.get(other);
      const known = firstTable.get(from);
      if (
        indexOther !== undefined &&
        (known === undefined || indexOther < known)
      )
        firstTable.set(from, indexOther);
    }
  }
  const outer = outerAll
    .map((node, index) => ({ node, index }))
    .sort(
      (a, b) =>
        (firstTable.get(a.node.id) ?? Infinity) -
          (firstTable.get(b.node.id) ?? Infinity) || a.index - b.index,
    )
    .map(({ node }) => node);

  // Bands are sized from circles alone; screen-space labels are culled later.
  const bandCount = outer.length > 48 ? 3 : outer.length > 24 ? 2 : 1;
  const bandSize = Math.ceil(outer.length / bandCount);
  let clearance = Math.max(domainReach, innerR + maxInnerR);
  const bands: { nodes: GraphNode[]; radius: number; angles: number[] }[] = [];
  for (let i = 0; i < bandCount && bandSize; i++) {
    const nodes = outer.slice(i * bandSize, (i + 1) * bandSize);
    const ring = placeRing(ringNodes(nodes), clearance);
    bands.push({ nodes, ...ring });
    clearance =
      ring.radius +
      Math.max(0, ...nodes.map((node) => nodeRadius(node.degree)));
  }
  let outerR = bands.at(-1)?.radius ?? 0;

  // Seed positions from the rings: the domain at the centre, tables on the
  // inner ring, pages on the outer ring in their link order.
  const simNodes: SimNode[] = [];
  const simById = new Map<string, SimNode>();
  const seed = (node: GraphNode, radius: number, angle: number) => {
    const sim: SimNode = {
      ...node,
      r: nodeRadius(node.degree),
      x: radius * Math.cos(angle),
      y: radius * Math.sin(angle),
    };
    simNodes.push(sim);
    simById.set(node.id, sim);
  };
  if (domain) seed(domain, 0, 0);
  tables.forEach((node, k) => seed(node, innerR, innerRing.angles[k]));
  const bandRadius = new Map<string, number>();
  for (const band of bands) {
    band.nodes.forEach((node, k) => {
      seed(node, band.radius, band.angles[k]);
      bandRadius.set(node.id, band.radius);
    });
  }

  // Leave room for force-driven motion before checking the fallback seed.
  innerR *= 1.18;
  outerR *= 1.18;
  for (const [id, radius] of bandRadius) bandRadius.set(id, radius * 1.18);
  for (const node of simNodes) {
    node.x *= 1.18;
    node.y *= 1.18;
  }
  // Rare combinations can already overlap at the ring seed. Expand
  // both rings together until the fallback is genuinely clear as well.
  while (hasOverlaps(simNodes)) {
    innerR *= 1.5;
    outerR *= 1.5;
    for (const [id, radius] of bandRadius) bandRadius.set(id, radius * 1.5);
    for (const node of simNodes) {
      node.x *= 1.5;
      node.y *= 1.5;
    }
  }
  const seedPositions = simNodes.map(({ x, y }) => ({ x, y }));
  const ringRadiusOf = (node: SimNode) =>
    node.type === "domain"
      ? 0
      : node.type === "table"
        ? innerR
        : bandRadius.get(node.id)!;
  const simulation = forceSimulation<SimNode, SimLink>(simNodes)
    .force(
      "link",
      forceLink<SimNode, SimLink>(
        graph.edges.map((edge) => ({
          source: simById.get(edge.from)!,
          target: simById.get(edge.to)!,
          edgeType: edge.type,
        })),
      )
        .distance((link) => {
          const type = (link as SimLink & { edgeType: GraphEdgeType }).edgeType;
          if (type === "membership") return innerR;
          if (type === "asset-link") return Math.max(60, outerR - innerR);
          return Math.max(60, outerR * 0.8);
        })
        .strength(0.035),
    )
    .force("charge", forceManyBody<SimNode>().strength(-5))
    .force(
      "collide",
      forceCollide<SimNode>().radius((node) => node.r + GAP / 2),
    )
    .force(
      "radial",
      forceRadial<SimNode>(ringRadiusOf, 0, 0).strength((node) =>
        node.type === "domain" ? 0.9 : 0.8,
      ),
    )
    .randomSource(seededRandom(RING_SEED))
    .stop();
  simulation.tick(SIMULATION_TICKS);

  let recovery: GraphLayout["recovery"] = "none";
  if (hasOverlaps(simNodes) || !ringsInOrder(simNodes)) {
    recovery = "collide";
    simulation.force("link", null).force("charge", null).force("radial", null);
    for (const node of simNodes) node.vx = node.vy = 0;
    simulation.tick(RECOVERY_TICKS);
    if (hasOverlaps(simNodes) || !ringsInOrder(simNodes)) {
      recovery = "seed";
      simNodes.forEach((node, i) => {
        node.x = seedPositions[i].x;
        node.y = seedPositions[i].y;
      });
    }
  }
  const positionedById = new Map(simNodes.map((node) => [node.id, node]));
  const nodes = graph.nodes.map((node) => positionedById.get(node.id)!);

  let minX = Infinity;
  let minY = Infinity;
  let maxX = -Infinity;
  let maxY = -Infinity;
  for (const node of nodes) {
    minX = Math.min(minX, node.x - node.r);
    minY = Math.min(minY, node.y - node.r);
    maxX = Math.max(maxX, node.x + node.r);
    maxY = Math.max(maxY, node.y + node.r);
  }
  for (const path of relationshipPaths({ nodes }, graph.edges)) {
    minX = Math.min(minX, path.bounds.minX);
    minY = Math.min(minY, path.bounds.minY);
    maxX = Math.max(maxX, path.bounds.maxX);
    maxY = Math.max(maxY, path.bounds.maxY);
  }
  const width = Math.ceil(maxX - minX) + 2 * MARGIN;
  const height = Math.ceil(maxY - minY) + 2 * MARGIN;
  const dx = MARGIN - minX;
  const dy = MARGIN - minY;
  for (const node of nodes) {
    node.x += dx;
    node.y += dy;
  }

  // Paths are computed again after translating nodes. Account for rounding
  // in the two equivalent floating-point expressions used by those paths.
  const roundoff = Math.max(width, height) * Number.EPSILON * 8;
  return {
    width,
    height,
    cx: dx,
    cy: dy,
    bounds: {
      minX: minX + dx - roundoff,
      minY: minY + dy - roundoff,
      maxX: maxX + dx + roundoff,
      maxY: maxY + dy + roundoff,
    },
    nodes,
    recovery,
  };
}

// A 2x3 affine matrix as returned by getScreenCTM() (viewBox -> screen).
export type Matrix = {
  a: number;
  b: number;
  c: number;
  d: number;
  e: number;
  f: number;
};

// clientToView maps a client (screen) point into viewBox coordinates through
// the inverse of the SVG's screen CTM, so zoom can anchor at the cursor even
// when the drawing is letterboxed inside a wider element. Returns the point
// unchanged for the identity matrix and (0, 0) when no CTM is available.
export function clientToView(
  m: Matrix | null,
  x: number,
  y: number,
): { x: number; y: number } {
  if (!m) return { x: 0, y: 0 };
  const det = m.a * m.d - m.b * m.c;
  if (!det) return { x: 0, y: 0 };
  const ia = m.d / det;
  const ib = -m.b / det;
  const ic = -m.c / det;
  const id = m.a / det;
  const ie = (m.c * m.f - m.d * m.e) / det;
  const iff = (m.b * m.e - m.a * m.f) / det;
  return { x: ia * x + ic * y + ie, y: ib * x + id * y + iff };
}

// ctmScale is the viewBox-to-screen zoom factor of a screen CTM; a pan delta
// in screen pixels divides by it to move the right distance in viewBox units.
export function ctmScale(m: Matrix | null): number {
  if (!m) return 1;
  const det = Math.abs(m.a * m.d - m.b * m.c);
  return det ? Math.sqrt(det) : 1;
}
