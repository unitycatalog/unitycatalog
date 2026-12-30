import { describe, expect, it, vi, beforeEach } from "vitest";
import { screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";

vi.mock("@tanstack/react-router", () => import("@/test/tanstack-router-mock"));

import { setParams } from "@/test/tanstack-router-mock";
import {
  renderWithProviders,
  type RpcHandlers,
  type UcHandler,
} from "@/test/providers";
import { TableType } from "@/gen/uc/v1/table_pb";
import PermissionsPanel from "@/components/PermissionsPanel";
import CatalogTree from "@/components/CatalogTree";

beforeEach(() => setParams({}));

describe("PermissionsPanel", () => {
  const handler: UcHandler = ({ path }) =>
    path.includes("/permissions/")
      ? {
          httpStatus: 200,
          ok: true,
          body: JSON.stringify({
            privilege_assignments: [
              { principal: "ada@x.io", privileges: ["SELECT", "MODIFY"] },
            ],
          }),
        }
      : { httpStatus: 404, ok: false, body: "{}" };

  it("renders principals and their privileges", async () => {
    renderWithProviders(
      <PermissionsPanel securableType="table" fullName="main.default.events" />,
      { handler },
    );
    await waitFor(() =>
      expect(screen.getByText("ada@x.io")).toBeInTheDocument(),
    );
    expect(screen.getByText("SELECT")).toBeInTheDocument();
    expect(screen.getByText("MODIFY")).toBeInTheDocument();
  });

  it("shows a placeholder when there are no grants", async () => {
    renderWithProviders(
      <PermissionsPanel securableType="catalog" fullName="main" />,
      {
        handler: () => ({
          httpStatus: 200,
          ok: true,
          body: JSON.stringify({ privilege_assignments: [] }),
        }),
      },
    );
    await waitFor(() =>
      expect(screen.getByText("No privileges granted.")).toBeInTheDocument(),
    );
  });
});

describe("CatalogTree", () => {
  const identity = { catalogName: "main", schemaName: "default" };
  const rpc: RpcHandlers = {
    catalogs: { listCatalogs: () => ({ catalogs: [{ name: "main" }] }) },
    schemas: {
      listSchemas: () => ({ schemas: [{ ...identity, name: "default" }] }),
    },
    tables: {
      listTables: () => ({
        tables: [{ ...identity, name: "t1", tableType: TableType.MANAGED }],
      }),
    },
    views: {
      listViews: () => ({ views: [{ ...identity, name: "mv1" }] }),
    },
    volumes: {
      listVolumes: () => ({ volumes: [{ ...identity, name: "v1" }] }),
    },
    functions: {
      listFunctions: () => ({ functions: [{ ...identity, name: "f1" }] }),
    },
    models: {
      listRegisteredModels: () => ({
        models: [{ ...identity, name: "m1" }],
      }),
    },
  };

  it("auto-expands the active catalog/schema and lazy-loads each group", async () => {
    // Seed the route so the catalog + schema nodes open on mount and Tables
    // (defaultOpen) loads without a click.
    setParams({ catalog: "main", schema: "default" });
    renderWithProviders(<CatalogTree />, { rpc });

    expect(await screen.findByText("main")).toBeInTheDocument();
    expect(await screen.findByText("default")).toBeInTheDocument();
    expect(await screen.findByText("t1")).toBeInTheDocument();

    // Expand the other three groups to exercise their item link branches.
    await userEvent.click(screen.getByRole("button", { name: /Volumes/ }));
    expect(await screen.findByText("v1")).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: /Functions/ }));
    expect(await screen.findByText("f1")).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: /Models/ }));
    expect(await screen.findByText("m1")).toBeInTheDocument();

    // The table item deep-links to its detail route.
    expect(screen.getByRole("link", { name: /t1/ })).toHaveAttribute(
      "href",
      "/catalog/main/default/table/t1",
    );
  });

  it("shows an empty state when there are no catalogs", async () => {
    renderWithProviders(<CatalogTree />, {
      rpc: { catalogs: { listCatalogs: () => ({ catalogs: [] }) } },
    });
    expect(await screen.findByText("No catalogs.")).toBeInTheDocument();
  });

  it("opens and highlights the active metric-view route", async () => {
    setParams({
      catalog: "main",
      schema: "default",
      view: "mv1",
    });
    renderWithProviders(<CatalogTree />, { rpc });

    const link = await screen.findByRole("link", { name: /mv1/ });
    expect(link).toHaveAttribute("href", "/catalog/main/default/view/mv1");
    expect(link).toHaveClass("bg-accent");
  });

  it("scopes the active table highlight to catalog, schema, and name", async () => {
    setParams({ catalog: "main", schema: "dev", table: "events" });
    renderWithProviders(<CatalogTree />, {
      rpc: {
        catalogs: {
          listCatalogs: () => ({
            catalogs: [{ name: "main" }, { name: "other" }],
          }),
        },
        schemas: {
          listSchemas: ({ catalog }) => ({
            schemas:
              catalog?.name === "main"
                ? [{ name: "dev" }, { name: "prod" }]
                : [{ name: "dev" }],
          }),
        },
        tables: {
          listTables: ({ schema }) => ({
            tables:
              schema?.catalogName === "main" && schema?.name === "dev"
                ? [{ name: "events" }, { name: "users" }]
                : [{ name: "events" }],
          }),
        },
      },
    });

    const prodLink = await screen.findByRole("link", { name: "prod" });
    await userEvent.click(
      within(prodLink.parentElement!).getByRole("button", { name: "Expand" }),
    );

    const otherLink = screen.getByRole("link", { name: "other" });
    await userEvent.click(
      within(otherLink.parentElement!).getByRole("button", { name: "Expand" }),
    );
    const otherDevLink = await within(otherLink.closest("li")!).findByRole(
      "link",
      { name: "dev" },
    );
    await userEvent.click(
      within(otherDevLink.parentElement!).getByRole("button", {
        name: "Expand",
      }),
    );

    await waitFor(() => {
      expect(screen.getAllByRole("link", { name: "events" })).toHaveLength(3);
    });

    const eventsLinks = screen.getAllByRole("link", { name: "events" });
    const devEvents = eventsLinks.find(
      (link) => link.getAttribute("href") === "/catalog/main/dev/table/events",
    );
    const prodEvents = eventsLinks.find(
      (link) => link.getAttribute("href") === "/catalog/main/prod/table/events",
    );
    const otherEvents = eventsLinks.find(
      (link) => link.getAttribute("href") === "/catalog/other/dev/table/events",
    );
    const devUsers = screen.getByRole("link", { name: "users" });

    expect(devEvents).toHaveClass("bg-accent");
    expect(devUsers).toHaveAttribute("href", "/catalog/main/dev/table/users");
    expect(devUsers).not.toHaveClass("bg-accent");
    expect(prodEvents).not.toHaveClass("bg-accent");
    expect(otherEvents).not.toHaveClass("bg-accent");
  });
});
