import type { ReactNode } from "react";
import { vi } from "vitest";

// A minimal stand-in for @tanstack/react-router so components that use Link /
// useParams / useNavigate / Navigate can render without a real router tree.
// Test files opt in with:  vi.mock("@tanstack/react-router", () => import("@/test/tanstack-router-mock"));

// Shared spies tests can import to assert navigation and control params.
export const navigateMock = vi.fn();
export let paramsValue: Record<string, string> = {};

export let searchValue: Record<string, unknown> = {};

export let locationStateValue: Record<string, unknown> = {};

export function setParams(params: Record<string, string>) {
  paramsValue = params;
}

export function setSearch(search: Record<string, unknown>) {
  searchValue = search;
}

export function setLocationState(state: Record<string, unknown> | undefined) {
  locationStateValue = state ?? {};
}

export function Link({
  to,
  params,
  search,
  children,
  activeProps,
  activeOptions: _activeOptions,
  disabled,
  ...rest
}: {
  to?: string;
  params?: Record<string, string>;
  search?: Record<string, string | undefined>;
  children?: ReactNode;
  activeProps?: { className?: string };
  activeOptions?: unknown;
  disabled?: boolean;
  [key: string]: unknown;
}) {
  // A disabled link keeps its element but has no href, as the real router
  // renders it: role link and aria-disabled.
  if (disabled) {
    const { className: disabledClass } = rest as { className?: string };
    return (
      <a role="link" aria-disabled="true" className={disabledClass}>
        {children}
      </a>
    );
  }
  // Render a plain anchor whose href is the interpolated route and query
  // string, so tests can assert link targets without the real router.
  let href = to ?? "#";
  if (params) {
    for (const [k, v] of Object.entries(params))
      href = href.replace(`$${k}`, v);
  }
  if (search) {
    const query = new URLSearchParams(
      Object.entries(search).filter(
        (entry): entry is [string, string] => entry[1] !== undefined,
      ),
    ).toString();
    if (query) href += `?${query}`;
  }
  const { className, "aria-label": ariaLabel } = rest as {
    className?: string;
    "aria-label"?: string;
  };
  const pathname = window.location.pathname;
  const isActive = to && (pathname === to || pathname.startsWith(`${to}/`));
  return (
    <a
      href={href}
      aria-label={ariaLabel}
      className={[className, isActive && activeProps?.className]
        .filter(Boolean)
        .join(" ")}
    >
      {children}
    </a>
  );
}

export function useParams() {
  return paramsValue;
}

export function useSearch() {
  return searchValue;
}

// The one slice of router state components read today: the location state
// (history state) carried by the navigation that rendered the page.
export function useRouterState(opts?: {
  select?: (state: unknown) => unknown;
}) {
  const state = { location: { state: locationStateValue } };
  return opts?.select ? opts.select(state) : state;
}

export function useNavigate() {
  return navigateMock;
}

export const routerMock = {
  subscribe() {
    return () => {};
  },
  history: {
    location: {
      pathname: "/domains/finance/graph",
      href: "/domains/finance/graph",
      state: {} as Record<string, unknown>,
    },
    replace(href: string, state: Record<string, unknown>) {
      this.location = { ...this.location, href, state };
    },
  },
};
export function useRouter() {
  return routerMock;
}

export function Navigate({ to }: { to: string }) {
  return <div data-testid="navigate" data-to={to} />;
}

export function Outlet() {
  return <div data-testid="outlet" />;
}
