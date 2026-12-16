import { describe, expect, it, vi } from "vitest";
import { create } from "@bufbuild/protobuf";
import { createClient } from "@connectrpc/connect";
import { screen } from "@testing-library/react";
import { PageService } from "@/gen/uc/v1/page_pb";
import { AssetLinkSchema } from "@/gen/uc/v1/snippet_pb";
import { makeTransport, renderWithProviders } from "@/test/providers";
import { typedPageRpc } from "@/test/typedPageFakes";
import AssetLinkList from "@/components/AssetLinkList";

vi.mock("@tanstack/react-router", () => import("@/test/tanstack-router-mock"));

describe("AssetLinkList page links", () => {
  it("routes a prefixed create's bare UUID response to the page", async () => {
    const source = "11111111-1111-4111-8111-111111111111";
    const target = "22222222-2222-4222-8222-222222222222";
    const fake = typedPageRpc({
      pages: [
        { id: source, displayName: "Source" },
        { id: target, displayName: "Target" },
      ],
    });
    const client = createClient(
      PageService,
      makeTransport(undefined, { pages: fake.pages }),
    );
    const { assetLink } = await client.createPageAssetLink({
      pageId: source,
      category: "RELATED_ASSETS",
      assetType: "ASSET_TYPE_ACCOUNT_PAGE",
      assetId: `pages/${target}`,
    });
    expect(assetLink?.assetId).toBe(target);
    renderWithProviders(
      <AssetLinkList
        links={[
          create(AssetLinkSchema, {
            category: "RELATED_ASSETS",
            assetType: assetLink?.assetType,
            assetId: assetLink?.assetId,
          }),
        ]}
      />,
    );
    expect(screen.getByRole("link", { name: target })).toHaveAttribute(
      "href",
      `/pages/${target}`,
    );
  });

  it("wraps unknown asset names at separators", () => {
    const name = "unknown_asset.name";
    renderWithProviders(
      <AssetLinkList
        links={[
          create(AssetLinkSchema, {
            category: "RELATED_ASSETS",
            assetType: "ASSET_TYPE_FUTURE",
            assetId: name,
          }),
        ]}
      />,
    );

    const renderedName = screen.getByText(name);
    expect(renderedName).toHaveClass(
      "min-w-0",
      "max-w-full",
      "[overflow-wrap:anywhere]",
    );
    expect(renderedName).not.toHaveClass("break-words");
    expect(renderedName.querySelectorAll("wbr")).toHaveLength(2);
  });
});

it("links a resource-form account page", () => {
  renderWithProviders(
    <AssetLinkList
      links={[
        create(AssetLinkSchema, {
          category: "RELATED_ASSETS",
          assetType: "ASSET_TYPE_ACCOUNT_PAGE",
          assetId: "pages/new-page",
        }),
      ]}
    />,
  );
  expect(screen.getByRole("link", { name: "pages/new-page" })).toHaveAttribute(
    "href",
    "/pages/new-page",
  );
});

it("keeps table UUIDs and unsafe URLs as plain text", () => {
  renderWithProviders(
    <AssetLinkList
      links={[
        create(AssetLinkSchema, {
          category: "RELATED_ASSETS",
          assetType: "ASSET_TYPE_UC_TABLE",
          assetId: "123e4567-e89b-12d3-a456-426614174000",
        }),
        create(AssetLinkSchema, {
          category: "SOURCE",
          assetType: "ASSET_TYPE_EXTERNAL_URL",
          assetId: "javascript:alert(1)",
        }),
      ]}
    />,
  );
  expect(
    screen.getByText("123e4567-e89b-12d3-a456-426614174000"),
  ).not.toHaveAttribute("href");
  expect(
    screen.queryByRole("link", { name: /javascript/ }),
  ).not.toBeInTheDocument();
});
