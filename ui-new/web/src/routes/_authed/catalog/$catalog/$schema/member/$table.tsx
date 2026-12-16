import { createFileRoute } from "@tanstack/react-router";
import DomainMemberResolver from "@/pages/DomainMemberResolver";

export const Route = createFileRoute(
  "/_authed/catalog/$catalog/$schema/member/$table",
)({ component: RouteComponent });

function RouteComponent() {
  const { catalog, schema, table } = Route.useParams();
  return (
    <DomainMemberResolver catalog={catalog} schema={schema} table={table} />
  );
}
