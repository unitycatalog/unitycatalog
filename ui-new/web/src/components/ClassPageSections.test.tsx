import { create } from "@bufbuild/protobuf";
import { screen, within } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import { PageSchema } from "@/gen/uc/v1/page_pb";
import { renderWithProviders } from "@/test/providers";
import { typedPageRpc } from "@/test/typedPageFakes";
import ClassPageSections from "@/components/ClassPageSections";

vi.mock("@tanstack/react-router", () => import("@/test/tanstack-router-mock"));

describe("class properties table", () => {
  it("constrains and wraps long property values in every column", async () => {
    const name = "property" + "x".repeat(200);
    const description = "description" + "y".repeat(4000);
    const fake = typedPageRpc({
      pages: [
        {
          id: "11111111-1111-4111-8111-111111111111",
          displayName: "Class",
          pageType: "CLASS",
        },
        {
          id: "property",
          displayName: name,
          pageType: "PROPERTY",
          appliesTo: "pages/11111111-1111-4111-8111-111111111111",
          datatype: "STRING",
          description,
          dataMapping: {
            assetType: "ASSET_TYPE_UC_TABLE",
            assetId: `a.b.${"c".repeat(200)}`,
          },
          column: "column" + "z".repeat(200),
        },
      ],
    });
    renderWithProviders(
      <ClassPageSections
        page={create(PageSchema, {
          name: "pages/11111111-1111-4111-8111-111111111111",
          pageType: "CLASS",
        })}
        onPreview={() => {}}
      />,
      { rpc: { pages: fake.pages } },
    );
    const button = await screen.findByRole("button", { name });
    expect(button).toHaveClass(
      "underline",
      "focus-visible:ring-2",
      "text-left",
    );
    const table = button.closest("table")!;
    expect(table).toHaveClass("table-fixed", "w-full");
    const cells = within(button.closest("tr")!).getAllByRole("cell");
    expect(cells).toHaveLength(5);
    for (const cell of cells) {
      expect(cell).toHaveClass("whitespace-normal", "[overflow-wrap:anywhere]");
      expect(cell).not.toHaveClass("break-words");
    }
    expect(cells[4]).toHaveTextContent(description);
  });
});
