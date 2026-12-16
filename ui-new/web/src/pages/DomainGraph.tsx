import {
  Fragment,
  useCallback,
  useEffect,
  useId,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
} from "react";
import { Link, useNavigate, useRouter } from "@tanstack/react-router";
import { Expand, Minus, Network, Plus } from "lucide-react";
import { useGetDomain, useListDomainAssets } from "@/hooks/domains";
import {
  GRAPH_NODE_LIMIT,
  useDomainGraphAssets,
} from "@/hooks/domainGraphAssets";
import {
  useGetPage,
  useListAllPageAssetLinks,
  useListPages,
} from "@/hooks/pages";
import type { Domain, DomainAsset } from "@/gen/uc/v1/domain_pb";
import type { PageSummary } from "@/gen/uc/v1/page_pb";
import {
  buildDomainGraph,
  clientToView,
  ctmScale,
  cullGraphLabels,
  cullRelationshipLabels,
  addRelationshipCallouts,
  repairSelectedNodeLabels,
  reservePriorityGraphLabels,
  relationshipPaths,
  directedEdgeId,
  directedEdgeLabel,
  isDirectedEdge,
  fitGraphView,
  layoutDomainGraph,
  nodeLabelLeader,
  CONTROLS_RESERVE,
  LEGEND_RESERVE,
  pageRef,
  resizeGraphView,
  graphContentKey,
  type DomainGraph,
  type GraphEdgeType,
  type GraphLayout,
  type GraphNode,
  type Matrix,
  type PageLinkRef,
  type View,
  type VisibleGraphLabel,
} from "@/lib/domainGraph";
import { plainExcerpt } from "@/lib/excerpt";
import {
  cardinalityLabel,
  pageIdOf,
  pageTypeLabel,
  CLASS_RELATION_CATEGORIES,
  DATA_MAPPING_CATEGORY,
} from "@/lib/typedPages";
import { splitFullName } from "@/lib/uc";
import { cn } from "@/lib/utils";
import EntityHeader from "@/components/EntityHeader";
import { QueryState } from "@/components/QueryState";
import { Button } from "@/components/ui/button";

const MIN_ZOOM = 0.3;
const MAX_ZOOM = 3;
const ZOOM_STEP = 1.25;
// A press that moves less than this is a click, not a drag.
const DRAG_THRESHOLD = 3;
// Canvas size used until the real element has been measured (environments
// without layout, like tests).
export const DEFAULT_VIEWPORT = { width: 1000, height: 620 };
const NO_LEGEND_RESERVE = { width: 0, height: 0 };
// A browser Back can leave an entry before the debounce expires. Keep that
// entry's pending snapshot until it becomes current again; never key by domain.
const pendingEntryViews = new Map<string, string>();
const MAX_PENDING_ENTRIES = 64;

// A legend color: fill classes for the circle and the swatch, plus the
// color's hue angle for the distinctness test; null marks a neutral.
export type PaletteEntry = { fill: string; bg: string; hue: number | null };

export const typeFills: Record<"domain" | "table" | "page", PaletteEntry> = {
  domain: { fill: "fill-primary", bg: "bg-primary", hue: null },
  table: { fill: "fill-chart-2", bg: "bg-chart-2", hue: 185 },
  page: { fill: "fill-chart-4", bg: "bg-chart-4", hue: 84 },
};

// Typed pages share the page palette; this mapping isolates their shape encoding.
const PAGE_SHAPES = {
  CLASS: "class",
  PROPERTY: "property",
  RELATIONSHIP: "relationship",
} as const;
type PageShape = (typeof PAGE_SHAPES)[keyof typeof PAGE_SHAPES] | "page";
function pageShape(type?: string): PageShape {
  return PAGE_SHAPES[type as keyof typeof PAGE_SHAPES] ?? "page";
}
function PageShapeMark({ shape, r }: { shape: PageShape; r: number }) {
  const fill = typeFills.page.fill;
  switch (shape) {
    case "class":
      return (
        <g data-page-shape={shape}>
          <circle
            r={r - 1}
            fill="none"
            className="stroke-chart-4"
            strokeWidth={2.5}
          />
          <circle r={Math.max(0, r - 4)} className={fill} />
        </g>
      );
    case "property":
      return (
        <polygon
          data-page-shape={shape}
          points={`0,${-r * 0.8} ${r * 0.8},0 0,${r * 0.8} ${-r * 0.8},0`}
          className={fill}
          opacity={0.75}
        />
      );
    case "relationship":
      return (
        <rect
          data-page-shape={shape}
          x={-r * 0.7}
          y={-r * 0.7}
          width={r * 1.4}
          height={r * 1.4}
          rx={r * 0.3}
          className={fill}
          opacity={0.88}
        />
      );
    case "page":
      return <circle data-page-shape={shape} r={r} className={fill} />;
  }
}

function nodeFill(node: GraphNode): PaletteEntry {
  return typeFills[node.type];
}

function typeLabel(type: GraphNode["type"]): string {
  return type[0].toUpperCase() + type.slice(1);
}

function nodeTypeLabel(node: GraphNode): string {
  return typeLabel(node.type);
}

function accessibleNodeType(node: GraphNode): string {
  return node.type === "page" && pageShape(node.pageType) !== "page"
    ? pageTypeLabel(node.pageType ?? "")
    : nodeTypeLabel(node);
}

// What names the node: tables are known by their full name, everything else
// by the display name users see (the resource ids of pages are
// opaque).
function displayName(node: GraphNode): string {
  return node.type === "table" ? node.fullName : node.name;
}

// The route carries the bare domain ID; the knowledge filters take the
// resource name, domains/{domain_id}.
export default function DomainGraph({
  domainId,
  node,
}: {
  domainId: string;
  node?: string;
}) {
  const domainName = `domains/${domainId}`;
  const domain = useGetDomain(domainId);
  const assets = useListDomainAssets(domainId);
  const pages = useListPages({ domain: domainName });
  const graphPages = pages.data?.pages ?? [];
  // Ordinary pages always remain nodes; relationship pages can instead be edges.
  const pageNodeIds = new Set(
    graphPages
      .filter(
        (page) =>
          page.pageType !== "RELATIONSHIP" &&
          (!page.domain || page.domain === domainName),
      )
      .map(pageRef),
  );
  const tableBudget = Math.max(0, GRAPH_NODE_LIMIT - 1 - pageNodeIds.size);
  const graphAssets = useDomainGraphAssets(
    assets.data ?? [],
    assets.isSuccess && pages.isSuccess,
    tableBudget,
  );
  const pageLinks = useListAllPageAssetLinks(
    graphPages.map((page) => pageRef(page)),
    graphPages.some((page) => page.pageType === "CLASS")
      ? [
          "SOURCE",
          "RELATED_ASSETS",
          ...CLASS_RELATION_CATEGORIES,
          DATA_MAPPING_CATEGORY,
        ]
      : ["SOURCE", "RELATED_ASSETS"],
  );

  const isLoading =
    domain.isLoading ||
    assets.isLoading ||
    graphAssets.isLoading ||
    pages.isLoading ||
    pageLinks.isLoading;
  const error =
    domain.error ??
    assets.error ??
    graphAssets.error ??
    pages.error ??
    pageLinks.error;

  return (
    <div>
      <EntityHeader
        name="Graph"
        Icon={Network}
        root={{ label: "Domains", to: "/domains" }}
        parent={{
          label: domainId,
          to: "/domains/$domain",
          params: { domain: domainId },
        }}
        tagKey={domain.data?.tagKey}
      />
      <div className="p-6">
        <QueryState
          isLoading={isLoading}
          error={error}
          onRetry={() =>
            void Promise.all([
              domain.refetch(),
              assets.refetch(),
              graphAssets.refetch(),
              pages.refetch(),
              pageLinks.refetch(),
            ])
          }
        >
          <GraphCanvas
            domainId={domainId}
            node={node}
            domain={domain.data}
            assets={graphAssets.data?.assets ?? []}
            assetsTruncated={graphAssets.data?.truncated ?? false}
            requestLimitHit={graphAssets.data?.requestLimitHit ?? false}
            pages={graphPages}
            pageLinks={pageLinks.data ?? []}
          />
        </QueryState>
      </div>
    </div>
  );
}

type GraphCanvasProps = {
  domainId: string;
  node?: string;
  domain?: Domain;
  assets: DomainAsset[];
  assetsTruncated: boolean;
  requestLimitHit: boolean;
  pages: PageSummary[];
  pageLinks: PageLinkRef[];
};

function GraphCanvas({
  domainId,
  node,
  domain,
  assets,
  assetsTruncated,
  requestLimitHit,
  pages,
  pageLinks,
}: GraphCanvasProps) {
  const navigate = useNavigate();
  const fullGraph = useMemo(
    () => (domain ? buildDomainGraph(domain, assets, pages, pageLinks) : null),
    [domain, assets, pages, pageLinks],
  );
  const truncated =
    assetsTruncated ||
    requestLimitHit ||
    (fullGraph?.nodes.length ?? 0) >= GRAPH_NODE_LIMIT;
  const graph = useMemo(() => {
    if (!fullGraph || fullGraph.nodes.length <= GRAPH_NODE_LIMIT)
      return fullGraph;
    const prioritized = [
      ...fullGraph.nodes.filter((item) => item.type === "domain"),
      ...fullGraph.nodes.filter((item) => item.type === "page"),
      ...fullGraph.nodes.filter((item) => item.type === "table"),
    ];
    const ids = new Set(
      prioritized.slice(0, GRAPH_NODE_LIMIT).map((item) => item.id),
    );
    const edges = fullGraph.edges.filter(
      (edge) => ids.has(edge.from) && ids.has(edge.to),
    );
    const nodes = fullGraph.nodes
      .filter((item) => ids.has(item.id))
      .map((item) => ({
        ...item,
        degree: edges.filter(
          (edge) => edge.from === item.id || edge.to === item.id,
        ).length,
      }));
    return { ...fullGraph, nodes, edges };
  }, [fullGraph]);
  // The queries can return fresh arrays with identical content, notably when
  // there are no page links. Only refit when the graph itself changes.
  const graphContent = JSON.stringify(graph);
  const layout = useMemo(
    () => (graph ? layoutDomainGraph(graph) : null),
    // graphContent includes all node and edge fields used by the layout.
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [graphContent],
  );
  useEffect(() => {
    if (graph && node && !graph.nodes.some((item) => item.id === node)) {
      void navigate({
        to: "/domains/$domain/graph",
        params: { domain: domainId },
        search: { node: undefined },
        state: true,
        replace: true,
      });
    }
  }, [graph, node, navigate, domainId]);
  if (!graph || !layout) return null;
  if (graph.nodes.length <= 1) {
    return (
      <>
        {truncated && (
          <p role="status" className="mb-2 text-sm text-muted-foreground">
            Showing first {graph.nodes.length} graph{" "}
            {graph.nodes.length === 1 ? "node" : "nodes"}
            {requestLimitHit ? " (list request limit reached)." : "."}
          </p>
        )}
        <p className="text-sm text-muted-foreground">
          {requestLimitHit
            ? "No tables or knowledge loaded before the request limit."
            : "No tables or knowledge in this domain yet."}
        </p>
      </>
    );
  }
  return (
    <>
      {truncated && (
        <p role="status" className="mb-2 text-sm text-muted-foreground">
          Showing first {graph.nodes.length} graph{" "}
          {graph.nodes.length === 1 ? "node" : "nodes"}
          {requestLimitHit ? " (list request limit reached)." : "."}
        </p>
      )}
      <GraphView
        key={domainId}
        domainId={domainId}
        node={node}
        domain={domain!}
        graph={graph}
        layout={layout}
      />
      <GraphRelationships graph={graph} />
    </>
  );
}

function GraphView({
  domainId,
  node,
  domain,
  graph,
  layout,
}: {
  domainId: string;
  node?: string;
  domain: NonNullable<GraphCanvasProps["domain"]>;
  graph: DomainGraph;
  layout: GraphLayout;
}) {
  const navigate = useNavigate();
  const router = useRouter();
  const arrowId = useId();
  const canvasRef = useRef<HTMLDivElement>(null);
  const svgRef = useRef<SVGSVGElement>(null);
  const graphKey = useMemo(
    () => graphContentKey(JSON.stringify(graph)),
    [graph],
  );
  const [historyPath] = useState(() => router.history.location.pathname);
  const [savedView] = useState(() => {
    const state = router.history.location.state as {
      domainGraphView?: string;
      __TSR_key?: string;
      key?: string;
    };
    const key = state.__TSR_key ?? state.key;
    return (
      (key ? pendingEntryViews.get(key) : undefined) ??
      state.domainGraphView ??
      null
    );
  });
  const [viewport, setViewport] = useState(DEFAULT_VIEWPORT);
  const [legendExpanded, setLegendExpanded] = useState<boolean>(() => {
    try {
      const saved = savedView && JSON.parse(savedView);
      if (
        saved?.graphKey === graphKey &&
        typeof saved.legendExpanded === "boolean"
      )
        return saved.legendExpanded;
    } catch {
      // Malformed history state uses the graph-size default.
    }
    return layout.nodes.length <= 40;
  });
  const legendReserve = legendExpanded ? LEGEND_RESERVE : NO_LEGEND_RESERVE;
  const fitAllView = fitGraphView(
    layout,
    viewport,
    legendReserve,
    CONTROLS_RESERVE,
  );
  const minZoom = Math.min(MIN_ZOOM, fitAllView.scale);
  const [view, setView] = useState<View>(() => fitAllView);
  const [selectedId, setSelectedId] = useState<string | null>(node ?? null);
  useEffect(() => {
    setSelectedId(
      node && layout.nodes.some((item) => item.id === node) ? node : null,
    );
  }, [node, layout]);
  const restored = useRef(false);
  const skipSave = useRef(false);
  const isAutoFit = useRef(true);
  const previousViewport = useRef(viewport);
  const previousLegend = useRef(legendExpanded);
  const previousLayout = useRef(layout);
  const saveTimer = useRef<ReturnType<typeof setTimeout> | null>(null);
  const pendingView = useRef<{
    serialized: string;
    state: { domainGraphView?: string };
    key: string | undefined;
  } | null>(null);
  const selected = layout.nodes.find((item) => item.id === selectedId) ?? null;
  // A selected page's description or body comes from its detail read.
  const pageDetails = useGetPage(selected?.type === "page" ? selected.ref : "");

  // Measure the dock change before paint rather than waiting for an observer.
  // This also covers keyboard and programmatic activation without pointer events.
  useLayoutEffect(() => {
    const rect = canvasRef.current?.getBoundingClientRect();
    if (rect?.width && rect.height)
      setViewport((current) =>
        current.width === rect.width && current.height === rect.height
          ? current
          : { width: rect.width, height: rect.height },
      );
  }, [!!selected]);

  // Measure the canvas in pixels, including when the dock changes its width;
  // environments without layout keep the default.
  useEffect(() => {
    const el = canvasRef.current;
    if (!el) return;
    const measure = () => {
      const rect = el.getBoundingClientRect();
      if (rect.width && rect.height)
        setViewport((current) =>
          current.width === rect.width && current.height === rect.height
            ? current
            : { width: rect.width, height: rect.height },
        );
    };
    measure();
    const observer =
      typeof ResizeObserver === "undefined"
        ? null
        : new ResizeObserver(measure);
    observer?.observe(el);
    window.addEventListener("resize", measure);
    return () => {
      observer?.disconnect();
      window.removeEventListener("resize", measure);
    };
  }, []);

  // Untouched views refit; manually adjusted views keep their centre on resize.
  useLayoutEffect(() => {
    const rect = canvasRef.current?.getBoundingClientRect();
    if (
      rect?.width &&
      rect.height &&
      (rect.width !== viewport.width || rect.height !== viewport.height)
    )
      return;
    if (restored.current) {
      const previous = previousViewport.current;
      const resized =
        previous.width !== viewport.width ||
        previous.height !== viewport.height;
      const fitChanged =
        previousLegend.current !== legendExpanded ||
        previousLayout.current !== layout;
      previousViewport.current = viewport;
      previousLegend.current = legendExpanded;
      previousLayout.current = layout;
      if (resized || (isAutoFit.current && fitChanged)) {
        const fit = fitGraphView(
          layout,
          viewport,
          legendReserve,
          CONTROLS_RESERVE,
        );
        skipSave.current = true;
        setView((current) =>
          resizeGraphView(current, previous, viewport, fit, isAutoFit.current),
        );
      }
      return;
    }
    let next = fitGraphView(layout, viewport, legendReserve, CONTROLS_RESERVE);
    if (savedView) {
      try {
        const saved = JSON.parse(savedView);
        if (
          saved.graphKey === graphKey &&
          saved.width === viewport.width &&
          saved.height === viewport.height &&
          saved.legendExpanded === legendExpanded &&
          Number.isFinite(saved.view?.x) &&
          Number.isFinite(saved.view?.y) &&
          Number.isFinite(saved.view?.scale) &&
          saved.view.scale >= Math.min(MIN_ZOOM, next.scale) &&
          saved.view.scale <= MAX_ZOOM &&
          saved.view.x + layout.bounds.maxX * saved.view.scale > 0 &&
          saved.view.x + layout.bounds.minX * saved.view.scale <
            viewport.width &&
          saved.view.y + layout.bounds.maxY * saved.view.scale > 0 &&
          saved.view.y + layout.bounds.minY * saved.view.scale < viewport.height
        ) {
          next = saved.view;
          isAutoFit.current = saved.isAutoFit === true;
        }
      } catch {
        /* malformed history state falls back to fit */
      }
    }
    restored.current = true;
    previousViewport.current = viewport;
    skipSave.current = true;
    setView(next);
  }, [layout, viewport, legendReserve, graphKey, legendExpanded, savedView]);

  const flushHistoryView = useCallback(() => {
    if (saveTimer.current) clearTimeout(saveTimer.current);
    saveTimer.current = null;
    const pending = pendingView.current;
    if (!pending) return;
    pendingView.current = null;
    // Keep the router's current entry state in sync without notifying it.
    pending.state.domainGraphView = pending.serialized;
    const currentState = window.history.state as {
      __TSR_key?: string;
      key?: string;
    } | null;
    const currentKey = currentState?.__TSR_key ?? currentState?.key;
    if (
      pending.key &&
      currentKey === pending.key &&
      window.location.pathname === historyPath
    ) {
      try {
        // The router wraps the instance method to reload; use the native method.
        window.History.prototype.replaceState.call(
          window.history,
          { ...currentState, domainGraphView: pending.serialized },
          "",
          window.location.href,
        );
        if (pendingEntryViews.get(pending.key) === pending.serialized)
          pendingEntryViews.delete(pending.key);
      } catch {
        // A browser can reject history writes; leave navigation operational.
      }
    }
  }, [historyPath]);

  useEffect(() => {
    if (!restored.current) return;
    if (skipSave.current) {
      skipSave.current = false;
      return;
    }
    const location = router.history.location;
    if (location.pathname !== historyPath) return;
    const serialized = JSON.stringify({
      graphKey,
      width: viewport.width,
      height: viewport.height,
      legendExpanded,
      view,
      isAutoFit: isAutoFit.current,
    });
    const key = location.state.__TSR_key ?? location.state.key;
    pendingView.current = {
      serialized,
      state: location.state as { domainGraphView?: string },
      key,
    };
    if (key) {
      pendingEntryViews.delete(key);
      pendingEntryViews.set(key, serialized);
      if (pendingEntryViews.size > MAX_PENDING_ENTRIES)
        pendingEntryViews.delete(pendingEntryViews.keys().next().value!);
    }
    if (saveTimer.current) clearTimeout(saveTimer.current);
    saveTimer.current = setTimeout(flushHistoryView, 300);
  }, [
    router,
    historyPath,
    graphKey,
    viewport,
    legendExpanded,
    view,
    flushHistoryView,
  ]);

  useEffect(() => {
    const unsubscribe = router.subscribe("onBeforeNavigate", flushHistoryView);
    const onLink = (event: MouseEvent) => {
      if ((event.target as Element | null)?.closest?.("a[href]"))
        flushHistoryView();
    };
    document.addEventListener("click", onLink, true);
    window.addEventListener("pagehide", flushHistoryView);
    return () => {
      unsubscribe();
      document.removeEventListener("click", onLink, true);
      window.removeEventListener("pagehide", flushHistoryView);
      flushHistoryView();
    };
  }, [router, flushHistoryView]);

  const posById = useMemo(
    () => new Map(layout.nodes.map((node) => [node.id, node])),
    [layout],
  );

  const paths = useMemo(
    () => relationshipPaths(layout, graph.edges),
    [layout, graph.edges],
  );
  const pathEdges = useMemo(
    () => new Set(paths.map((path) => path.edge)),
    [paths],
  );

  // Selecting a node dims every node and edge not linked to it.
  const related = useMemo(() => {
    if (!selectedId || !selected) return null;
    const nodeIds = new Set([selectedId]);
    const edges = new Set<DomainGraph["edges"][number]>();
    const relationshipIds = new Set<string>();
    for (const edge of graph.edges) {
      if (edge.from === selectedId || edge.to === selectedId) {
        nodeIds.add(edge.from);
        nodeIds.add(edge.to);
        edges.add(edge);
        if (isDirectedEdge(edge)) relationshipIds.add(directedEdgeId(edge));
      }
    }
    return { nodeIds, edges, relationshipIds };
  }, [graph, selectedId, selected]);

  const isViewRefitting =
    previousViewport.current.width !== viewport.width ||
    previousViewport.current.height !== viewport.height ||
    (isAutoFit.current && previousLegend.current !== legendExpanded);
  const labelHistory = useRef<{
    graphKey: string;
    layout: GraphLayout;
    viewport: { width: number; height: number };
    selectedId: string | null;
    legendExpanded: boolean;
    labels: VisibleGraphLabel[];
  } | null>(null);
  const { nodeLabels: visibleLabels, relationshipLabels } = useMemo(() => {
    const history = labelHistory.current;
    const previous =
      history?.graphKey === graphKey &&
      history.layout === layout &&
      history.viewport.width === viewport.width &&
      history.viewport.height === viewport.height &&
      history.selectedId === selectedId &&
      history.legendExpanded === legendExpanded
        ? history.labels
        : [];
    const legend = legendExpanded ? LEGEND_RESERVE : { width: 80, height: 45 };
    const obstacles = [
      {
        minX: 0,
        minY: viewport.height - legend.height,
        maxX: legend.width,
        maxY: viewport.height,
      },
      {
        minX: viewport.width - CONTROLS_RESERVE.width,
        minY: viewport.height - 144,
        maxX: viewport.width,
        maxY: viewport.height,
      },
    ];
    const inlineHistory = previous.filter((label) => !label.callout);
    const excludedCalloutIds = new Set(
      previous.filter((label) => label.callout).map((label) => label.id),
    );
    const reservation = reservePriorityGraphLabels(
      layout,
      graph.edges,
      paths,
      view,
      selectedId,
      viewport,
      obstacles,
      inlineHistory,
      excludedCalloutIds,
    );
    const nodeLabels = cullGraphLabels(
      layout,
      graph.edges,
      view,
      selectedId,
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
      nodeLabels,
      viewport,
      obstacles,
      graph.edges,
      inlineWork,
      inlineHistory,
      selectedId,
    );
    const relationshipLabels = addRelationshipCallouts(
      paths,
      layout,
      view,
      nodeLabels,
      inline,
      viewport,
      obstacles,
      {
        candidates: 0,
        previous,
        selectedId,
        inlineUsed: inlineWork.candidates,
        edges: graph.edges,
      },
    );
    const repaired = repairSelectedNodeLabels(
      layout,
      view,
      selectedId,
      nodeLabels,
      relationshipLabels,
      viewport,
      obstacles,
    );
    return {
      nodeLabels: new Map(repaired.map((label) => [label.id, label])),
      relationshipLabels,
    };
  }, [
    layout,
    graph.edges,
    paths,
    view,
    selectedId,
    viewport,
    legendExpanded,
    graphKey,
  ]);
  useLayoutEffect(() => {
    labelHistory.current = isViewRefitting
      ? null
      : {
          graphKey,
          layout,
          viewport,
          selectedId,
          legendExpanded,
          labels: relationshipLabels,
        };
  }, [
    graphKey,
    layout,
    viewport,
    selectedId,
    legendExpanded,
    relationshipLabels,
    isViewRefitting,
  ]);

  const selectNode = (nodeId: string | null) => {
    flushHistoryView();
    setSelectedId(nodeId);
    void navigate({
      to: "/domains/$domain/graph",
      params: { domain: domainId },
      search: { node: nodeId ?? undefined },
      state: true,
      replace: true,
    });
  };

  const zoomAt = (factor: number, px: number, py: number) => {
    isAutoFit.current = false;
    setView((v) => {
      const scale = Math.min(MAX_ZOOM, Math.max(minZoom, v.scale * factor));
      const k = scale / v.scale;
      return { scale, x: px - k * (px - v.x), y: py - k * (py - v.y) };
    });
  };

  // Wheel zoom around the cursor, attached natively so preventDefault is
  // honored (React registers wheel handlers as passive). The cursor is mapped
  // through the SVG's own screen CTM, which is the canvas's pixel space.
  useEffect(() => {
    const svg = svgRef.current;
    if (!svg) return;
    const onWheel = (e: WheelEvent) => {
      e.preventDefault();
      const point = clientToView(
        svg.getScreenCTM() as Matrix | null,
        e.clientX,
        e.clientY,
      );
      zoomAt(e.deltaY < 0 ? ZOOM_STEP : 1 / ZOOM_STEP, point.x, point.y);
    };
    svg.addEventListener("wheel", onWheel, { passive: false });
    return () => svg.removeEventListener("wheel", onWheel);
  }, [fitAllView.scale, viewport.height, viewport.width]);

  // Drag to pan from anywhere on the canvas that is not a node or an overlay,
  // with pointer capture so the drag keeps coming back when the pointer
  // leaves. Deltas go through the CTM scale, so the canvas tracks the pointer
  // at every zoom.
  const pan = useRef<{
    pointerId: number;
    startX: number;
    startY: number;
    viewX: number;
    viewY: number;
  } | null>(null);
  // Whether the current press has moved past the drag threshold; a press that
  // stayed put is a click and clears the selection, a drag does not.
  const pressMoved = useRef(false);
  const onOverlay = (target: EventTarget | null) =>
    !!(target as Element | null)?.closest?.(
      "[data-graph-node], [data-graph-overlay]",
    );
  const onPointerDown = (e: React.PointerEvent<HTMLDivElement>) => {
    // Only the primary pointer (left button, first touch) pans.
    if (e.isPrimary === false || onOverlay(e.target)) return;
    pressMoved.current = false;
    pan.current = {
      pointerId: e.pointerId,
      startX: e.clientX,
      startY: e.clientY,
      viewX: view.x,
      viewY: view.y,
    };
    e.currentTarget.setPointerCapture?.(e.pointerId);
  };
  const onPointerMove = (e: React.PointerEvent<HTMLDivElement>) => {
    const drag = pan.current;
    if (!drag || drag.pointerId !== e.pointerId) return;
    const scale = ctmScale(svgRef.current?.getScreenCTM() as Matrix | null);
    const dx = (e.clientX - drag.startX) / scale;
    const dy = (e.clientY - drag.startY) / scale;
    if (!pressMoved.current) {
      if (
        Math.hypot(e.clientX - drag.startX, e.clientY - drag.startY) <=
        DRAG_THRESHOLD
      )
        return;
      pressMoved.current = true;
      isAutoFit.current = false;
    }
    setView((v) => ({ ...v, x: drag.viewX + dx, y: drag.viewY + dy }));
  };
  const endPan = (e: React.PointerEvent<HTMLDivElement>) => {
    if (pan.current?.pointerId !== e.pointerId) return;
    pan.current = null;
    e.currentTarget.releasePointerCapture?.(e.pointerId);
  };
  const onPointerUp = (e: React.PointerEvent<HTMLDivElement>) => endPan(e);
  const onPointerCancel = (e: React.PointerEvent<HTMLDivElement>) => {
    pan.current = null;
    pressMoved.current = false;
    e.currentTarget.releasePointerCapture?.(e.pointerId);
  };
  // A drag is not a click: only a press that stayed put clears the selection.
  const onBackgroundClick = (e: React.MouseEvent<HTMLDivElement>) => {
    if (onOverlay(e.target)) return;
    if (!pressMoved.current) selectNode(null);
  };

  const clear = () => selectNode(null);
  const onCanvasKeyDown = (e: React.KeyboardEvent<HTMLDivElement>) => {
    if (e.ctrlKey || e.metaKey || e.altKey) return;
    if (e.target !== e.currentTarget) return;

    const step = e.shiftKey ? 120 : 40;
    if (["ArrowLeft", "ArrowRight", "ArrowUp", "ArrowDown"].includes(e.key))
      isAutoFit.current = false;
    switch (e.key) {
      case "ArrowLeft":
        setView((v) => ({ ...v, x: v.x - step }));
        break;
      case "ArrowRight":
        setView((v) => ({ ...v, x: v.x + step }));
        break;
      case "ArrowUp":
        setView((v) => ({ ...v, y: v.y - step }));
        break;
      case "ArrowDown":
        setView((v) => ({ ...v, y: v.y + step }));
        break;
      case "+":
      case "=":
        zoomAt(ZOOM_STEP, viewport.width / 2, viewport.height / 2);
        break;
      case "-":
        zoomAt(1 / ZOOM_STEP, viewport.width / 2, viewport.height / 2);
        break;
      case "0":
        isAutoFit.current = true;
        setView(fitAllView);
        break;
      default:
        return;
    }
    e.preventDefault();
  };

  return (
    <div
      className="flex h-[max(420px,calc(100vh-13rem))] w-full"
      onKeyDown={(e) => {
        if (e.key === "Escape" && !e.ctrlKey && !e.metaKey && !e.altKey)
          clear();
      }}
    >
      <div
        ref={canvasRef}
        data-testid="graph-canvas"
        role="group"
        tabIndex={0}
        aria-label={`Graph of domain ${domainId}. Focus here and use arrow keys to pan, + and - to zoom, and 0 to reset the view.`}
        className="relative h-[max(420px,calc(100vh-13rem))] min-w-0 flex-1 overflow-hidden rounded-md border bg-card bg-[radial-gradient(color-mix(in_oklab,var(--color-muted-foreground)_30%,transparent)_1.5px,transparent_1.5px)] [background-size:16px_16px] focus-visible:outline-2 focus-visible:outline-foreground focus-visible:outline-offset-2"
        onKeyDown={onCanvasKeyDown}
        onPointerDown={onPointerDown}
        onPointerMove={onPointerMove}
        onPointerUp={onPointerUp}
        onPointerCancel={onPointerCancel}
        onClick={onBackgroundClick}
      >
        <svg
          ref={svgRef}
          className="h-full w-full touch-none"
          aria-label={`Graph of domain ${domainId}`}
        >
          <defs>
            <marker
              id={arrowId}
              viewBox="0 0 8 8"
              refX={8}
              refY={4}
              markerWidth={8 / view.scale}
              markerHeight={8 / view.scale}
              orient="auto"
              markerUnits="userSpaceOnUse"
            >
              <path d="M 0 0 L 8 4 L 0 8 Z" className="fill-muted-foreground" />
            </marker>
          </defs>
          <g
            data-testid="graph-viewport"
            transform={`translate(${view.x} ${view.y}) scale(${view.scale})`}
          >
            {graph.edges.map((edge, index) => {
              if (pathEdges.has(edge)) return null;
              const from = posById.get(edge.from)!;
              const to = posById.get(edge.to)!;
              return (
                <line
                  key={index}
                  x1={from.x}
                  y1={from.y}
                  x2={to.x}
                  y2={to.y}
                  strokeWidth={1.25}
                  className="stroke-muted-foreground/50"
                  opacity={related && !related.edges.has(edge) ? 0.15 : 1}
                />
              );
            })}

            {paths.map(({ edge, d }) => {
              if (!isDirectedEdge(edge))
                return (
                  <path
                    key={JSON.stringify([edge.type, edge.from, edge.to])}
                    data-edge-type={edge.type}
                    d={d}
                    fill="none"
                    strokeWidth={1.25}
                    className="stroke-muted-foreground/50"
                    opacity={related && !related.edges.has(edge) ? 0.15 : 1}
                  />
                );
              const label = directedEdgeLabel(edge);
              const paths = (
                <>
                  <path
                    d={d}
                    fill="none"
                    stroke="transparent"
                    strokeWidth={12}
                    vectorEffect="non-scaling-stroke"
                  >
                    <title>{label}</title>
                  </path>
                  <path
                    data-relationship={edge.relationship?.name}
                    data-edge-type={edge.type}
                    d={d}
                    markerEnd={`url(#${arrowId})`}
                    fill="none"
                    strokeWidth={edge.type === "property" ? 1 : 1.5}
                    strokeDasharray={
                      edge.type === "class-link" ? "4 3" : undefined
                    }
                    vectorEffect="non-scaling-stroke"
                    className="stroke-muted-foreground"
                  >
                    <title>{label}</title>
                  </path>
                </>
              );
              const opacity = related && !related.edges.has(edge) ? 0.15 : 1;
              return edge.relationship ? (
                <Link
                  key={directedEdgeId(edge)}
                  to="/pages/$page"
                  params={{ page: pageIdOf(edge.relationship.name) }}
                  data-graph-overlay
                  tabIndex={-1}
                  aria-label={label}
                  style={{ opacity }}
                >
                  {paths}
                </Link>
              ) : (
                <g key={directedEdgeId(edge)} opacity={opacity}>
                  {paths}
                </g>
              );
            })}

            <g className="pointer-events-none">
              {relationshipLabels.map((label) => (
                <Fragment key={label.id}>
                  {label.leader && (
                    <line
                      data-relationship-leader={label.id}
                      data-relationship-callout={label.callout ? "" : undefined}
                      aria-hidden="true"
                      x1={label.leader.x}
                      y1={label.leader.y}
                      x2={label.leader.endX}
                      y2={label.leader.endY}
                      strokeWidth={label.callout ? 1 : 1 / view.scale}
                      vectorEffect={
                        label.callout ? "non-scaling-stroke" : undefined
                      }
                      className={
                        label.callout
                          ? "stroke-muted-foreground/60"
                          : "stroke-muted-foreground"
                      }
                      opacity={
                        related && !related.relationshipIds.has(label.id)
                          ? 0.15
                          : 1
                      }
                    />
                  )}
                  <text
                    data-relationship-label={label.id}
                    opacity={
                      related && !related.relationshipIds.has(label.id)
                        ? 0.15
                        : 1
                    }
                    x={label.x}
                    y={label.y}
                    textAnchor="middle"
                    dominantBaseline="central"
                    fontSize={12 / view.scale}
                    paintOrder="stroke"
                    strokeWidth={3 / view.scale}
                    strokeLinejoin="round"
                    className="fill-foreground stroke-card select-none"
                  >
                    {label.text}
                  </text>
                </Fragment>
              ))}
            </g>
            <g data-testid="graph-nodes">
              {layout.nodes.map((node) => {
                const dimmed = related && !related.nodeIds.has(node.id);
                return (
                  <g
                    key={node.id}
                    data-graph-node
                    data-node-id={node.id}
                    transform={`translate(${node.x} ${node.y})`}
                    opacity={dimmed ? 0.25 : 1}
                  >
                    {node.id === selectedId && (
                      <circle
                        r={node.r + 5}
                        className="fill-none stroke-ring"
                        strokeWidth={2}
                        vectorEffect="non-scaling-stroke"
                      />
                    )}
                    {node.type === "page" &&
                    pageShape(node.pageType) !== "page" ? (
                      <g
                        tabIndex={0}
                        role="button"
                        aria-label={`${accessibleNodeType(node)} ${displayName(node)}`}
                        className="group cursor-pointer outline-none"
                        onClick={() => selectNode(node.id)}
                        onKeyDown={(e) => {
                          if (e.key === "Enter" || e.key === " ") {
                            e.preventDefault();
                            selectNode(node.id);
                          }
                        }}
                      >
                        <circle
                          data-focus-ring
                          r={node.r + 5}
                          className="pointer-events-none fill-none stroke-transparent group-focus-visible:stroke-foreground"
                          strokeWidth={2}
                          vectorEffect="non-scaling-stroke"
                        />
                        <PageShapeMark
                          shape={pageShape(node.pageType)}
                          r={node.r}
                        />
                        <title>{displayName(node)}</title>
                      </g>
                    ) : (
                      <circle
                        data-page-shape={
                          node.type === "page" ? "page" : undefined
                        }
                        r={node.r}
                        vectorEffect="non-scaling-stroke"
                        tabIndex={0}
                        role="button"
                        aria-label={`${accessibleNodeType(node)} ${displayName(node)}`}
                        className={cn(
                          "cursor-pointer stroke-2 stroke-background outline-none focus-visible:stroke-foreground",
                          nodeFill(node).fill,
                        )}
                        onClick={() => selectNode(node.id)}
                        onKeyDown={(e) => {
                          if (e.key === "Enter" || e.key === " ") {
                            e.preventDefault();
                            selectNode(node.id);
                          }
                        }}
                      >
                        <title>{displayName(node)}</title>
                      </circle>
                    )}
                  </g>
                );
              })}
            </g>
            <g data-testid="graph-labels" className="pointer-events-none">
              {layout.nodes.map((node) => {
                const label = visibleLabels.get(node.id);
                if (!label) return null;
                const dimmed = related && !related.nodeIds.has(node.id);
                const leader = nodeLabelLeader(node, label, view);
                return (
                  <g
                    key={node.id}
                    data-label-for={node.id}
                    transform={`translate(${node.x} ${node.y})`}
                    opacity={dimmed ? 0.25 : 1}
                  >
                    {leader && (
                      <path
                        data-graph-leader
                        aria-hidden="true"
                        d={`M ${leader.endX - node.x} ${leader.endY - node.y} L ${leader.x - node.x} ${leader.y - node.y}`}
                        className="pointer-events-none fill-none stroke-muted-foreground/60"
                        strokeWidth={1}
                        vectorEffect="non-scaling-stroke"
                      />
                    )}
                    <text
                      data-graph-label
                      x={label.x - node.x}
                      y={label.y - node.y}
                      textAnchor={label.anchor}
                      dominantBaseline={label.baseline}
                      fontSize={12 / view.scale}
                      paintOrder="stroke"
                      strokeWidth={3 / view.scale}
                      strokeLinejoin="round"
                      className="pointer-events-none fill-foreground stroke-card select-none"
                    >
                      {label.text}
                    </text>
                  </g>
                );
              })}
            </g>
          </g>
        </svg>

        <div
          data-graph-overlay
          data-testid="graph-controls"
          className="absolute bottom-3 right-3 flex flex-col gap-1"
        >
          <Button
            variant="outline"
            size="icon"
            aria-label="Zoom in"
            title="Zoom in"
            onClick={() =>
              zoomAt(ZOOM_STEP, viewport.width / 2, viewport.height / 2)
            }
          >
            <Plus />
          </Button>
          <Button
            variant="outline"
            size="icon"
            aria-label="Zoom out"
            title="Zoom out"
            onClick={() =>
              zoomAt(1 / ZOOM_STEP, viewport.width / 2, viewport.height / 2)
            }
          >
            <Minus />
          </Button>
          <Button
            variant="outline"
            size="icon"
            aria-label="Fit whole graph"
            title="Fit whole graph"
            onClick={() => {
              isAutoFit.current = true;
              setView(fitAllView);
            }}
          >
            <Expand />
          </Button>
        </div>

        <Legend
          nodes={layout.nodes}
          edges={graph.edges}
          expanded={legendExpanded}
          onToggle={() => setLegendExpanded((value) => !value)}
        />
      </div>
      {selected && (
        <SelectionCard
          node={selected}
          domainId={domainId}
          domain={domain}
          edges={graph.edges}
          pageDetails={pageDetails.data}
          onClose={clear}
        />
      )}
    </div>
  );
}

function GraphRelationships({ graph }: { graph: DomainGraph }) {
  const relationships = graph.edges.filter(
    (edge) => edge.type === "relationship",
  );
  const typedEdges = graph.edges.filter(
    (edge) => isDirectedEdge(edge) && edge.type !== "relationship",
  );
  const posById = new Map(graph.nodes.map((node) => [node.id, node]));
  return (
    <>
      {!!graph.unavailableRelationships && (
        <p className="mt-3 text-sm text-muted-foreground">
          {graph.unavailableRelationships}{" "}
          {graph.unavailableProperties || graph.unavailableClassLinks
            ? graph.unavailableRelationships === 1
              ? "item cannot"
              : "items cannot"
            : graph.unavailableRelationships === 1
              ? "relationship cannot"
              : "relationships cannot"}{" "}
          {graph.unavailableProperties || graph.unavailableClassLinks
            ? "be drawn because the required class endpoints must be readable in this domain."
            : "be drawn because both endpoints must be readable classes in this domain."}
        </p>
      )}
      {typedEdges.length > 0 && (
        <section aria-label="Typed links" className="mt-3 space-y-2">
          <h2 className="text-sm font-medium">Typed links</h2>
          <ul className="grid gap-1 text-sm sm:grid-cols-2">
            {typedEdges.map((edge) => {
              const target = posById.get(edge.to)!;
              const text = `${posById.get(edge.from)!.name} · ${directedEdgeLabel(edge)} · ${displayName(target)}`;
              return (
                <li key={directedEdgeId(edge)} className="min-w-0 break-words">
                  <TypedTargetLink node={target} text={text} />
                </li>
              );
            })}
          </ul>
        </section>
      )}
      {relationships.length > 0 && (
        <section aria-label="Relationships" className="mt-3 space-y-2">
          <h2 className="text-sm font-medium">Relationships</h2>
          <ul className="grid gap-1 text-sm sm:grid-cols-2">
            {relationships.map((edge) => (
              <li key={edge.relationship!.name} className="min-w-0 break-words">
                <Link
                  to="/pages/$page"
                  params={{ page: pageIdOf(edge.relationship!.name) }}
                  className="underline underline-offset-2"
                >
                  {edge.relationship!.label} · {posById.get(edge.from)!.name} →{" "}
                  {posById.get(edge.to)!.name}
                  {edge.relationship!.cardinality &&
                    ` · ${cardinalityLabel(edge.relationship!.cardinality)}`}
                </Link>
              </li>
            ))}
          </ul>
        </section>
      )}
    </>
  );
}

function TypedTargetLink({ node, text }: { node: GraphNode; text: string }) {
  if (node.type === "page")
    return (
      <Link
        to="/pages/$page"
        params={{ page: node.ref }}
        className="underline underline-offset-2"
      >
        {text}
      </Link>
    );
  const [catalog, schema, name] = splitFullName(node.ref);
  return (
    <Link
      to="/catalog/$catalog/$schema/member/$table"
      params={{ catalog, schema, table: name }}
      className="underline underline-offset-2"
    >
      {text}
    </Link>
  );
}

const edgeTypeNames: Record<GraphEdgeType, string> = {
  membership: "Membership",
  "asset-link": "Asset links",
  "page-link": "Page links",
  relationship: "Relationships",
  "class-link": "Class links",
  property: "Properties",
  mapping: "Mappings",
};

// The dock names the node, describes it, counts its links, and links to its detail screen.
function SelectionCard({
  node,
  domainId,
  domain,
  edges,
  pageDetails,
  onClose,
}: {
  node: GraphNode;
  domainId: string;
  domain: NonNullable<GraphCanvasProps["domain"]>;
  edges: DomainGraph["edges"];
  pageDetails?: Awaited<ReturnType<typeof useGetPage>["data"]>;
  onClose: () => void;
}) {
  const counts: Record<GraphEdgeType, number> = {
    membership: 0,
    "asset-link": 0,
    "page-link": 0,
    relationship: 0,
    "class-link": 0,
    property: 0,
    mapping: 0,
  };
  for (const edge of edges) {
    if (edge.from === node.id || edge.to === node.id) counts[edge.type]++;
  }
  const rows: [string, number][] = [];
  for (const type of Object.keys(counts) as GraphEdgeType[]) {
    if (counts[type] > 0) rows.push([edgeTypeNames[type], counts[type]]);
  }
  rows.push(["Degree", node.degree]);
  rows.push(["Other links", node.otherLinks]);

  const excerpt =
    node.type === "table"
      ? `${nodeTypeLabel(node)} in ${splitFullName(node.ref).slice(0, 2).join(".")}`
      : node.type === "page"
        ? pageDetails?.description || pageDetails?.body || undefined
        : domain?.description || domain?.subtitle || undefined;
  const typeText =
    node.type === "page" && node.pageType
      ? `Page · ${pageTypeLabel(node.pageType)}`
      : nodeTypeLabel(node);

  return (
    <div
      data-testid="selection-card"
      className="h-full w-72 shrink-0 space-y-1 overflow-auto rounded-md border bg-card p-2 text-sm"
    >
      <Button
        variant="ghost"
        size="sm"
        aria-label="Close selection"
        onClick={onClose}
      >
        Close
      </Button>
      <div>
        <p className="break-words font-medium">{node.name}</p>
        {/* Resource ids are opaque; only a table's full name says something. */}
        {node.type === "table" && (
          <p className="break-all text-xs text-muted-foreground">
            {node.fullName}
          </p>
        )}
      </div>
      <p className="text-xs tracking-wide text-muted-foreground uppercase">
        {typeText}
      </p>
      {excerpt && (
        <p className="line-clamp-4 text-xs break-words whitespace-pre-line text-muted-foreground">
          {plainExcerpt(excerpt)}
        </p>
      )}
      <dl className="grid grid-cols-2 gap-x-3 gap-y-1 text-xs">
        {rows.map(([label, value]) => (
          <Fragment key={label}>
            <dt className="text-muted-foreground">{label}</dt>
            <dd>{value}</dd>
          </Fragment>
        ))}
      </dl>
      <DetailLink node={node} domainId={domainId} />
    </div>
  );
}

function DetailLink({ node, domainId }: { node: GraphNode; domainId: string }) {
  switch (node.type) {
    case "domain":
      return (
        <Button asChild variant="outline" size="sm">
          <Link to="/domains/$domain" params={{ domain: domainId }}>
            Open
          </Link>
        </Button>
      );
    case "table": {
      const [catalog, schema, table] = splitFullName(node.ref);
      return (
        <Button asChild variant="outline" size="sm">
          <Link
            to="/catalog/$catalog/$schema/member/$table"
            params={{ catalog, schema, table }}
          >
            Open
          </Link>
        </Button>
      );
    }
    case "page":
      return (
        <Button asChild variant="outline" size="sm">
          <Link to="/pages/$page" params={{ page: node.ref }}>
            Open
          </Link>
        </Button>
      );
  }
}

// The legend lists every type present — the domain, tables, pages, and each
// type with its swatch and count. It is a compact card in the
// bottom-left corner, the area the fit view keeps free.
function Legend({
  nodes,
  edges,
  expanded,
  onToggle,
}: {
  nodes: GraphNode[];
  edges: DomainGraph["edges"];
  expanded: boolean;
  onToggle: () => void;
}) {
  const items: {
    label: string;
    count: number;
    bg: string;
    shapes?: { label: string; count: number; shape: PageShape }[];
  }[] = [];
  const byType = (type: GraphNode["type"]) =>
    nodes.filter((node) => node.type === type).length;
  for (const type of ["domain", "table"] as const) {
    const n = byType(type);
    if (n > 0)
      items.push({
        label: `${typeLabel(type)}s`,
        count: n,
        bg: typeFills[type].bg,
      });
  }
  const pageNodes = nodes.filter((node) => node.type === "page");
  const relationships = new Set([
    ...pageNodes
      .filter((node) => node.pageType === "RELATIONSHIP")
      .map((node) => node.ref),
    ...edges.flatMap((edge) =>
      edge.relationship ? [pageIdOf(edge.relationship.name)] : [],
    ),
  ]).size;
  const shapes = (
    [
      ["Classes", "class"],
      ["Properties", "property"],
      ["Relationships", "relationship"],
      ["Pages", "page"],
    ] as const
  )
    .map(([label, shape]) => ({
      label,
      shape,
      count:
        shape === "relationship"
          ? relationships
          : pageNodes.filter((node) => pageShape(node.pageType) === shape)
              .length,
    }))
    .filter((entry) => entry.count > 0);
  if (pageNodes.length || relationships)
    items.push({
      label: "Pages",
      count: pageNodes.length,
      bg: typeFills.page.bg,
      ...(shapes.some((entry) => entry.shape !== "page") ? { shapes } : {}),
    });

  return (
    <div
      data-graph-overlay
      data-testid="graph-legend"
      className="absolute bottom-3 left-3 max-h-60 overflow-auto rounded-md border bg-card/95 p-2 text-[10px] shadow-md"
    >
      <button
        type="button"
        aria-expanded={expanded}
        className="mb-1 font-semibold"
        onClick={onToggle}
      >
        Legend
      </button>
      {expanded && (
        <ul className="space-y-0.5">
          {items.map((item) => (
            <li key={item.label} className="flex items-center gap-1.5">
              <span
                aria-hidden
                className={cn("inline-block h-2.5 w-2.5 rounded-full", item.bg)}
              />
              {item.shapes ? (
                <div>
                  {item.shapes.map((entry) => (
                    <div
                      key={entry.shape}
                      className="flex items-center gap-1.5"
                    >
                      <svg
                        data-legend-shape={entry.shape}
                        width={entry.shape === "relationship" ? "22" : "12"}
                        height="12"
                        viewBox={
                          entry.shape === "relationship"
                            ? "-6 -6 22 12"
                            : "-6 -6 12 12"
                        }
                        aria-hidden="true"
                      >
                        <PageShapeMark shape={entry.shape} r={5} />
                        {entry.shape === "relationship" && (
                          <path
                            data-legend-relationship-edge
                            d="M 6 0 L 15 0 M 12 -3 L 15 0 L 12 3"
                            fill="none"
                            className="stroke-muted-foreground"
                            strokeWidth={1.5}
                          />
                        )}
                      </svg>
                      <span>
                        {entry.label} ({entry.count})
                      </span>
                    </div>
                  ))}
                </div>
              ) : (
                <span>
                  {item.label} ({item.count})
                </span>
              )}
            </li>
          ))}
        </ul>
      )}
    </div>
  );
}
