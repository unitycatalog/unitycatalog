import type { ReactNode } from "react";
import { Navigate } from "@tanstack/react-router";
import { useAuth } from "@/context/auth-context";
import { QueryState } from "@/components/QueryState";
import Layout from "@/components/Layout";
import { isAuthenticationError } from "@/lib/errors";
import { Skeleton } from "@/components/ui/skeleton";

export default function AuthenticatedLayout({
  children,
}: {
  children: ReactNode;
}) {
  const {
    authEnabled,
    loading,
    currentUser,
    currentUserError,
    retryCurrentUser,
  } = useAuth();

  if (loading) {
    return (
      <div className="flex h-full items-center justify-center">
        <Skeleton className="h-8 w-48" />
      </div>
    );
  }

  if (authEnabled && isAuthenticationError(currentUserError)) {
    return <Navigate to="/login" />;
  }

  if (authEnabled && !currentUser) {
    return (
      <Layout>
        <QueryState
          isLoading={false}
          error={
            currentUserError ?? new Error("Could not verify the current user.")
          }
          onRetry={retryCurrentUser}
        >
          {children}
        </QueryState>
      </Layout>
    );
  }

  return <Layout>{children}</Layout>;
}
