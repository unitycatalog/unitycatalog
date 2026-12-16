import { useState } from "react";
import type { ReactNode } from "react";
import { PanelLeftClose, PanelLeftOpen, LogOut, User } from "lucide-react";
import { Link } from "@tanstack/react-router";
import { toast } from "sonner";
import { useAuth } from "@/context/auth-context";
import { useMetastoreAdmin } from "@/hooks/admin";
import Logo from "@/components/Logo";
import ThemeSwitcher from "@/components/ThemeSwitcher";
import CatalogTree from "@/components/CatalogTree";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuLabel,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";
import { cn } from "@/lib/utils";

// KnowledgeNav links the Ontology Manager screens.
function KnowledgeNav() {
  const admin = useMetastoreAdmin();
  const items = [
    { label: "Domains", to: "/domains" as const },
    { label: "Search", to: "/search" as const },
    ...(admin.data
      ? [
          { label: "Snippets", to: "/snippets" as const },
          { label: "Sources", to: "/sources" as const },
        ]
      : []),
  ];
  return (
    <nav aria-label="Knowledge" className="p-2">
      <span className="block px-2 pb-1 text-xs font-semibold uppercase tracking-wide text-muted-foreground">
        Knowledge
      </span>
      <ul className="space-y-0.5">
        <li>
          <Link
            to="/pages"
            search={{ state: "DRAFT" }}
            activeOptions={{ includeSearch: false }}
            activeProps={{
              className: "bg-accent text-accent-foreground font-medium",
            }}
            className="block rounded-md px-2 py-1 hover:bg-accent"
          >
            Pages
          </Link>
        </li>
        {admin.error && (
          <li
            role="alert"
            className="space-y-1 px-2 py-1 text-xs text-destructive"
          >
            <p>Unable to verify admin access.</p>
            <button
              type="button"
              className="underline"
              onClick={() => void admin.refetch()}
            >
              Retry admin access
            </button>
          </li>
        )}
        {items.map((item) => (
          <li key={item.label}>
            <Link
              to={item.to}
              activeProps={{
                className: "bg-accent text-accent-foreground font-medium",
              }}
              className="block rounded-md px-2 py-1 hover:bg-accent"
            >
              {item.label}
            </Link>
          </li>
        ))}
      </ul>
    </nav>
  );
}

export default function Layout({ children }: { children: ReactNode }) {
  const { authEnabled, hasAccessToken, currentUser, logout } = useAuth();
  const [navOpen, setNavOpen] = useState(true);
  // Identity is visible whenever the app knows who is signed in: a provider
  // session (auth enabled) or a pasted bearer token, which authenticates even
  // when the config does not advertise auth.
  const showIdentity = authEnabled || hasAccessToken;

  const email = currentUser?.emails?.[0]?.value ?? currentUser?.userName ?? "";
  const displayName = currentUser?.displayName || email || "anonymous";
  const signOut = () => {
    if (
      hasAccessToken &&
      !window.confirm(
        "Log out revokes this token for everyone using it. Continue?",
      )
    )
      return;
    void logout().catch((error: unknown) =>
      toast.error(
        `Sign out failed: ${error instanceof Error ? error.message : "Unity Catalog did not end the session."}`,
      ),
    );
  };

  return (
    <div className="flex h-full flex-col">
      <header className="sticky top-0 z-30 w-full border-b border-black/30 bg-neutral-900 shadow-sm">
        <div className="flex items-center justify-between px-4 py-2.5">
          <div className="flex items-center gap-3">
            <button
              type="button"
              onClick={() => setNavOpen((v) => !v)}
              aria-expanded={navOpen}
              aria-controls="primary-nav"
              aria-label={navOpen ? "Collapse navigation" : "Expand navigation"}
              title={navOpen ? "Collapse navigation" : "Expand navigation"}
              className="inline-flex h-8 w-8 items-center justify-center rounded-md text-white/90 transition hover:bg-white/15 focus:outline-none focus-visible:ring-2 focus-visible:ring-white/70"
            >
              {navOpen ? (
                <PanelLeftClose className="h-5 w-5" />
              ) : (
                <PanelLeftOpen className="h-5 w-5" />
              )}
            </button>
            <Logo className="h-7 w-auto" title="Unity Catalog" />
          </div>
          <div className="flex items-center gap-3">
            <ThemeSwitcher />
            {showIdentity && (
              <DropdownMenu>
                <DropdownMenuTrigger asChild>
                  <button
                    type="button"
                    className="inline-flex h-8 w-8 items-center justify-center rounded-full bg-white/90 text-neutral-900 transition hover:bg-white focus:outline-none focus-visible:ring-2 focus-visible:ring-white/70"
                    aria-label="Account"
                  >
                    <User className="h-4 w-4" />
                  </button>
                </DropdownMenuTrigger>
                <DropdownMenuContent align="end" className="w-56">
                  <DropdownMenuLabel>
                    <div className="flex flex-col">
                      <span className="truncate text-sm font-medium">
                        {displayName}
                      </span>
                      {email && (
                        <span className="truncate text-xs text-muted-foreground">
                          {email}
                        </span>
                      )}
                    </div>
                  </DropdownMenuLabel>
                  <DropdownMenuSeparator />
                  <DropdownMenuItem onClick={signOut}>
                    <LogOut className="mr-2 h-4 w-4" />
                    Log out
                  </DropdownMenuItem>
                </DropdownMenuContent>
              </DropdownMenu>
            )}
          </div>
        </div>
      </header>

      <div className="flex min-h-0 flex-1">
        <aside
          id="primary-nav"
          aria-hidden={!navOpen}
          className={cn(
            "shrink-0 overflow-hidden border-r bg-sidebar transition-[width] duration-300 ease-in-out",
            navOpen ? "w-72 border-border" : "w-0 border-transparent",
          )}
        >
          <div className="flex h-full w-72 flex-col">
            <div className="border-b text-sm">
              <KnowledgeNav />
            </div>
            <div className="flex items-center justify-between border-b px-3 py-2.5">
              <span className="text-xs font-semibold uppercase tracking-wide text-muted-foreground">
                Catalogs
              </span>
              {showIdentity && (
                <Badge variant={currentUser ? "default" : "secondary"}>
                  {currentUser ? "authenticated" : "anonymous"}
                </Badge>
              )}
            </div>
            <div className="min-h-0 flex-1 overflow-auto p-2 text-sm">
              <CatalogTree />
            </div>
            {showIdentity && (
              <div className="border-t p-3">
                <Button variant="outline" className="w-full" onClick={signOut}>
                  <LogOut className="mr-2 h-4 w-4" /> Log out
                </Button>
              </div>
            )}
          </div>
        </aside>
        <main className="relative min-h-0 flex-1 overflow-auto">
          {children}
        </main>
      </div>
    </div>
  );
}
