import {
  Link,
  Outlet,
  createRootRouteWithContext,
  useRouterState,
} from "@tanstack/react-router";
import type { QueryClient } from "@tanstack/react-query";
import AuthenticatedLayout from "@/components/AuthenticatedLayout";

// Router context is supplied in main.tsx (createRouter({ context: { queryClient } }))
// so route loaders can reach the shared TanStack Query client if needed.
export interface RouterContext {
  queryClient: QueryClient;
}

export const Route = createRootRouteWithContext<RouterContext>()({
  component: () => <Outlet />,
  notFoundComponent: NotFound,
});

function NotFound() {
  const pathname = useRouterState({
    select: (state) => state.location.pathname,
  });

  return (
    <AuthenticatedLayout>
      <div className="space-y-4 p-6">
        <h1 className="text-2xl font-semibold">Page not found</h1>
        <p className="text-sm text-muted-foreground">
          We couldn&apos;t find a page at <code>{pathname}</code>.
        </p>
        <Link
          to="/"
          className="text-sm font-medium underline underline-offset-4"
        >
          Go to the catalog
        </Link>
      </div>
    </AuthenticatedLayout>
  );
}
