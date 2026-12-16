import { useEffect, useRef, type ReactNode } from "react";
import { Code, ConnectError } from "@connectrpc/connect";
import { Link } from "@tanstack/react-router";
import { Button } from "@/components/ui/button";
import { Skeleton } from "@/components/ui/skeleton";
import { describeError } from "@/lib/errors";

// Whether the query failed because Unity Catalog rejected the caller's
// credentials (as opposed to any other failure), which is worth a sign-in link.
export function isUnauthenticatedError(error: Error): boolean {
  return error instanceof ConnectError && error.code === Code.Unauthenticated;
}

// QueryState renders the loading / error boilerplate shared by every page that
// wraps a single TanStack Query, delegating to `children` only once data is
// present. Keeps the pages free of repeated isLoading/error branches.
export function QueryState({
  isLoading,
  error,
  onRetry,
  retryNotFound = false,
  className,
  children,
}: {
  isLoading: boolean;
  error: Error | null;
  onRetry?: () => void;
  retryNotFound?: boolean;
  className?: string;
  children: ReactNode;
}) {
  const containerRef = useRef<HTMLDivElement>(null);
  const alertRef = useRef<HTMLDivElement>(null);
  const retrying = useRef(false);

  useEffect(() => {
    if (retrying.current && !isLoading) {
      if (error) alertRef.current?.focus();
      retrying.current = false;
    }
  }, [error, isLoading]);

  const notFound =
    error instanceof ConnectError && error.code === Code.NotFound;
  return (
    <div ref={containerRef} className={className} tabIndex={-1}>
      {isLoading ? (
        <div className="space-y-3">
          <Skeleton className="h-6 w-64" />
          <Skeleton className="h-24 w-full" />
        </div>
      ) : error ? (
        <div
          ref={alertRef}
          role="alert"
          tabIndex={-1}
          className="rounded-md bg-destructive/10 px-3 py-2 text-sm text-destructive"
        >
          <p>
            {describeError(error)}
            {isUnauthenticatedError(error) && (
              <>
                {" "}
                <Link to="/login" className="underline hover:no-underline">
                  Sign in
                </Link>
              </>
            )}
          </p>
          {onRetry && (!notFound || retryNotFound) && (
            <Button
              type="button"
              variant="outline"
              size="sm"
              className="mt-2"
              onClick={() => {
                retrying.current = true;
                containerRef.current?.focus();
                onRetry();
              }}
            >
              Try again
            </Button>
          )}
        </div>
      ) : (
        children
      )}
    </div>
  );
}
