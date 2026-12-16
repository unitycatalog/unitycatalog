import { createFileRoute } from "@tanstack/react-router";
import DomainGraph from "@/pages/DomainGraph";

// Non-nested form: $domain.tsx stays a leaf, so the domain screen keeps
// rendering as today instead of becoming a layout for the graph.
export const Route = createFileRoute("/_authed/domains/$domain_/graph")({
  validateSearch: (search: Record<string, unknown>): { node?: string } => ({
    node: typeof search.node === "string" ? search.node : undefined,
  }),
  component: RouteComponent,
});

function RouteComponent() {
  const { domain } = Route.useParams();
  const { node } = Route.useSearch();
  return <DomainGraph domainId={domain} node={node} />;
}
