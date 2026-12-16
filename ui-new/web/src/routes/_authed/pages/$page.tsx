import { createFileRoute } from "@tanstack/react-router";
import PageDetails, { parsePageDetailsSearch } from "@/pages/PageDetails";

export const Route = createFileRoute("/_authed/pages/$page")({
  validateSearch: parsePageDetailsSearch,
  component: RouteComponent,
});

function RouteComponent() {
  const { page } = Route.useParams();
  const { edit } = Route.useSearch();
  return <PageDetails key={page} pageId={page} initialEditing={edit} />;
}
