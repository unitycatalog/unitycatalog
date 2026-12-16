import { createFileRoute } from "@tanstack/react-router";
import Sources from "@/pages/Sources";
export const Route = createFileRoute("/_authed/sources/")({
  component: Sources,
});
