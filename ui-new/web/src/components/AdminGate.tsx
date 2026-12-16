import type { ReactNode } from "react";
import { useMetastoreAdmin } from "@/hooks/admin";
import { QueryState } from "@/components/QueryState";

export default function AdminGate({
  subject,
  children,
}: {
  subject: "snippets" | "sources";
  children: ReactNode;
}) {
  const admin = useMetastoreAdmin();
  return (
    <QueryState
      isLoading={admin.isLoading}
      error={admin.error}
      onRetry={admin.refetch}
    >
      {admin.data ? (
        children
      ) : (
        <p role="alert">Only metastore admins can view {subject}</p>
      )}
    </QueryState>
  );
}
