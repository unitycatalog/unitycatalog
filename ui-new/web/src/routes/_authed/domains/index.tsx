import { createFileRoute } from "@tanstack/react-router";
import DomainsList from "@/pages/DomainsList";

export const Route = createFileRoute("/_authed/domains/")({
  component: DomainsList,
});
