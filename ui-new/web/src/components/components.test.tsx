import { describe, expect, it, vi } from "vitest";
import { render, screen } from "@testing-library/react";
import { within } from "@testing-library/dom";
import userEvent from "@testing-library/user-event";
import { Table as TableIcon } from "lucide-react";
import { Code, ConnectError } from "@connectrpc/connect";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";

vi.mock("@tanstack/react-router", () => import("@/test/tanstack-router-mock"));

import MetaGrid from "@/components/MetaGrid";
import PropertiesCard from "@/components/PropertiesCard";
import DescriptionCard from "@/components/DescriptionCard";
import CatalogTree from "@/components/CatalogTree";
import { QueryState } from "@/components/QueryState";
import { renderWithProviders } from "@/test/providers";
import Logo from "@/components/Logo";
import CatalogCrumbs from "@/components/CatalogCrumbs";
import EntityHeader from "@/components/EntityHeader";
import ThemeSwitcher from "@/components/ThemeSwitcher";
import { ThemeProvider } from "@/lib/theme";

describe("MetaGrid", () => {
  it("renders label/value pairs and an em dash for missing values", () => {
    render(
      <MetaGrid
        items={[
          { label: "Owner", value: "me" },
          { label: "ID", value: undefined },
        ]}
      />,
    );
    expect(screen.getByText("Owner")).toBeInTheDocument();
    expect(screen.getByText("me")).toBeInTheDocument();
    expect(screen.getByText("—")).toBeInTheDocument();
  });
});

describe("PropertiesCard", () => {
  it("shows a placeholder when empty", () => {
    render(<PropertiesCard properties={{}} />);
    expect(screen.getByText("No properties.")).toBeInTheDocument();
  });
  it("renders property rows", () => {
    render(<PropertiesCard properties={{ a: "1", b: "2" }} />);
    expect(screen.getByText("a")).toBeInTheDocument();
    expect(screen.getByText("2")).toBeInTheDocument();
  });
});

describe("DescriptionCard", () => {
  it("renders the comment or a placeholder", () => {
    const { rerender } = render(<DescriptionCard comment="hello" />);
    expect(screen.getByText("hello")).toBeInTheDocument();
    rerender(<DescriptionCard comment={undefined} />);
    expect(screen.getByText("No description provided.")).toBeInTheDocument();
  });
});

describe("QueryState", () => {
  it("renders a skeleton while loading", () => {
    const { container } = render(
      <QueryState isLoading error={null}>
        <div>data</div>
      </QueryState>,
    );
    expect(screen.queryByText("data")).not.toBeInTheDocument();
    expect(container.querySelector('[data-slot="skeleton"]')).toBeTruthy();
  });
  it("renders the error message", () => {
    render(
      <QueryState isLoading={false} error={new Error("boom")}>
        <div>data</div>
      </QueryState>,
    );
    expect(screen.getByText("boom")).toBeInTheDocument();
  });
  it("renders and invokes retry only when a callback is provided", async () => {
    const onRetry = vi.fn();
    const { rerender } = render(
      <QueryState isLoading={false} error={new Error("boom")}>
        <div>data</div>
      </QueryState>,
    );
    expect(screen.queryByRole("button", { name: "Try again" })).toBeNull();

    rerender(
      <QueryState isLoading={false} error={new Error("boom")} onRetry={onRetry}>
        <div>data</div>
      </QueryState>,
    );
    await userEvent.click(screen.getByRole("button", { name: "Try again" }));
    expect(onRetry).toHaveBeenCalledOnce();
  });
  it("renders children when ready", () => {
    render(
      <QueryState isLoading={false} error={null}>
        <div>data</div>
      </QueryState>,
    );
    expect(screen.getByText("data")).toBeInTheDocument();
  });
  it("applies caller spacing classes to its stable container", () => {
    const { container } = render(
      <QueryState isLoading={false} error={null} className="space-y-4">
        <div>one</div>
        <div>two</div>
      </QueryState>,
    );

    expect(container.firstElementChild).toHaveClass("space-y-4");
  });
  it("keeps focus on its stable container during retry loading and after success", async () => {
    const { container, rerender } = render(
      <QueryState isLoading={false} error={new Error("boom")} onRetry={vi.fn()}>
        <div>data</div>
      </QueryState>,
    );
    const stableContainer = container.firstElementChild;
    expect(stableContainer).toHaveAttribute("tabindex", "-1");
    await userEvent.tab();
    await userEvent.keyboard("{Enter}");

    rerender(
      <QueryState isLoading error={null} onRetry={vi.fn()}>
        <div>data</div>
      </QueryState>,
    );
    expect(container.firstElementChild).toBe(stableContainer);
    expect(document.activeElement).toBe(stableContainer);

    rerender(
      <QueryState isLoading={false} error={null} onRetry={vi.fn()}>
        <div>data</div>
      </QueryState>,
    );
    expect(document.activeElement).toBe(stableContainer);
  });
  it("moves focus to the new alert when a retry fails again", async () => {
    const { rerender } = render(
      <QueryState isLoading={false} error={new Error("boom")} onRetry={vi.fn()}>
        <div>data</div>
      </QueryState>,
    );
    await userEvent.tab();
    await userEvent.keyboard("{Enter}");
    rerender(
      <QueryState isLoading error={null} onRetry={vi.fn()}>
        <div>data</div>
      </QueryState>,
    );
    rerender(
      <QueryState
        isLoading={false}
        error={new Error("still broken")}
        onRetry={vi.fn()}
      >
        <div>data</div>
      </QueryState>,
    );

    expect(document.activeElement).toBe(screen.getByRole("alert"));
  });
  it("does not offer retry for not-found errors", () => {
    render(
      <QueryState
        isLoading={false}
        error={new ConnectError("Page not found", Code.NotFound)}
        onRetry={vi.fn()}
      >
        <div>data</div>
      </QueryState>,
    );

    expect(screen.getByRole("alert")).toHaveTextContent("Page not found");
    expect(screen.queryByRole("button", { name: "Try again" })).toBeNull();
  });
});

describe("Logo", () => {
  it("renders an accessible titled svg", () => {
    render(<Logo title="Unity Catalog" />);
    expect(
      screen.getByRole("img", { name: "Unity Catalog" }),
    ).toBeInTheDocument();
  });
});

describe("CatalogCrumbs", () => {
  it("links ancestors and marks the leaf as the current page", () => {
    render(<CatalogCrumbs catalog="main" schema="default" leaf="events" />);
    const catalogLink = screen.getByRole("link", { name: "main" });
    expect(catalogLink).toHaveAttribute("href", "/catalog/main");
    const schemaLink = screen.getByRole("link", { name: "default" });
    expect(schemaLink).toHaveAttribute("href", "/catalog/main/default");
    // The leaf is the current page (aria-current), not a navigable anchor.
    const leaf = screen.getByText("events");
    expect(leaf).toHaveAttribute("aria-current", "page");
    expect(leaf).not.toHaveAttribute("href");
  });
});

describe("EntityHeader", () => {
  it("renders name, badges and actions", () => {
    render(
      <EntityHeader
        name="events"
        Icon={TableIcon}
        catalog="main"
        schema="default"
        badges={["MANAGED", "DELTA"]}
        actions={<button>Edit</button>}
      />,
    );
    expect(screen.getByRole("heading", { name: "events" })).toBeInTheDocument();
    expect(screen.getByText("MANAGED")).toBeInTheDocument();
    expect(screen.getByText("DELTA")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Edit" })).toBeInTheDocument();
  });
});

describe("ThemeSwitcher", () => {
  it("switches the active color mode", async () => {
    render(
      <ThemeProvider>
        <ThemeSwitcher />
      </ThemeProvider>,
    );
    await userEvent.click(screen.getByRole("button", { name: /dark theme/i }));
    expect(document.documentElement.dataset.colorMode).toBe("dark");
    expect(screen.getByRole("button", { name: /dark theme/i })).toHaveAttribute(
      "aria-pressed",
      "true",
    );
  });
});

it("announces Connect errors without their code and retains ordinary error messages", () => {
  const { rerender } = render(
    <QueryState
      isLoading={false}
      error={new ConnectError("server unavailable", Code.Unavailable)}
    >
      data
    </QueryState>,
  );
  expect(screen.getByRole("alert")).toHaveTextContent(/^server unavailable$/);
  rerender(
    <QueryState isLoading={false} error={new Error("ordinary failure")}>
      data
    </QueryState>,
  );
  expect(screen.getByRole("alert")).toHaveTextContent(/^ordinary failure$/);
});

it("uses helpful copy for permission-denied query errors", () => {
  render(
    <QueryState
      isLoading={false}
      error={new ConnectError("Access denied.", Code.PermissionDenied)}
    >
      data
    </QueryState>,
  );
  expect(screen.getByRole("alert")).toHaveTextContent(
    "You don't have permission to do this.",
  );
});

it("offers a sign-in link when Unity Catalog rejects the credentials", () => {
  render(
    <QueryState
      isLoading={false}
      error={new ConnectError("No authorization found.", Code.Unauthenticated)}
    >
      data
    </QueryState>,
  );
  const alert = screen.getByRole("alert");
  expect(alert).toHaveTextContent("No authorization found.");
  expect(within(alert).getByRole("link", { name: "Sign in" })).toHaveAttribute(
    "href",
    "/login",
  );
});

it("does not offer a sign-in link for other failures", () => {
  render(
    <QueryState
      isLoading={false}
      error={new ConnectError("server unavailable", Code.Unavailable)}
    >
      data
    </QueryState>,
  );
  expect(screen.queryByRole("link", { name: "Sign in" })).toBeNull();
});

it("links the catalog tree to sign-in when listing needs credentials", async () => {
  renderWithProviders(<CatalogTree />, {
    rpc: {
      catalogs: {
        listCatalogs: () => {
          throw new ConnectError(
            "No authorization found.",
            Code.Unauthenticated,
          );
        },
      },
    },
  });
  expect(await screen.findByRole("link", { name: "Sign in" })).toHaveAttribute(
    "href",
    "/login",
  );
});

it("gives focused tab panels the same visible ring as triggers", () => {
  render(
    <Tabs defaultValue="one">
      <TabsList>
        <TabsTrigger value="one">One</TabsTrigger>
      </TabsList>
      <TabsContent value="one">Panel</TabsContent>
    </Tabs>,
  );
  expect(screen.getByRole("tabpanel")).toHaveClass(
    "focus-visible:ring-[3px]",
    "focus-visible:ring-ring/50",
    "focus-visible:outline-1",
    "focus-visible:outline-ring",
  );
});
