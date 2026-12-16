import { Outlet, createFileRoute } from "@tanstack/react-router";
import AuthenticatedLayout from "@/components/AuthenticatedLayout";

// Pathless layout route: gates every authenticated page and wraps them in the
// app chrome (header + catalog sidebar). Auth state is resolved asynchronously
// (runtime /config + SCIM /Me), so the gate lives in the component rather than a
// synchronous beforeLoad redirect. When auth is disabled the gate is a no-op.
export const Route = createFileRoute("/_authed")({
  component: AuthedLayout,
});

function AuthedLayout() {
  return (
    <AuthenticatedLayout>
      <Outlet />
    </AuthenticatedLayout>
  );
}
