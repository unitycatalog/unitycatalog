import { create } from "@bufbuild/protobuf";
import { useState } from "react";
import { screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import { PageSchema } from "@/gen/uc/v1/page_pb";
import { renderWithProviders } from "@/test/providers";
import { typedPageRpc } from "@/test/typedPageFakes";
import TypedPageDetails from "@/components/TypedPageDetails";

vi.mock("@tanstack/react-router", () => import("@/test/tanstack-router-mock"));

describe("details layout", () => {
  it.each(["DEFAULT", "CLASS", "PROPERTY", "RELATIONSHIP"])(
    "uses the same fixed label column for %s",
    (pageType) => {
      const fake = typedPageRpc({ pages: [] });
      const { container } = renderWithProviders(
        <TypedPageDetails
          page={create(PageSchema, { name: "pages/example", pageType })}
          onPreview={() => {}}
        />,
        { rpc: { pages: fake.pages } },
      );
      const grid = container.querySelector("dl");
      expect(grid).toHaveClass(
        "grid-cols-[8rem_minmax(0,1fr)]",
        "[&>dd]:min-w-0",
        "[&>dd]:[overflow-wrap:anywhere]",
      );
    },
  );
});

describe("relationship details", () => {
  it.each([
    { axioms: undefined, tag: "SECTION", value: "—" },
    { axioms: "uc:a uc:b .", tag: "DETAILS", value: "uc:a uc:b ." },
  ])(
    "keeps $tag axioms structure and heading during a refetch",
    async ({ axioms, tag, value }) => {
      const page = create(PageSchema, { pageType: "RELATIONSHIP", axioms });
      const fake = typedPageRpc({ pages: [] });
      function Harness() {
        const [pending, setPending] = useState(false);
        return (
          <>
            <button onClick={() => setPending(true)}>Refetch</button>
            <TypedPageDetails
              page={page}
              onPreview={() => {}}
              pending={pending}
            />
          </>
        );
      }
      renderWithProviders(<Harness />, { rpc: { pages: fake.pages } });
      const heading = screen.getByRole("heading", { name: "Axioms", level: 2 });
      const block = heading.closest("section, details")!;
      expect(block.tagName).toBe(tag);
      expect(block).toHaveTextContent(value);
      await userEvent.click(screen.getByRole("button", { name: "Refetch" }));
      expect(screen.getByRole("heading", { name: "Axioms", level: 2 })).toBe(
        heading,
      );
      expect(heading.closest("section, details")).toBe(block);
      expect(block).toHaveTextContent("Loading…");
      expect(block).not.toHaveTextContent(value);
    },
  );

  it("left-aligns long origin and destination references within their values", async () => {
    const origin = `Origin ${"o".repeat(200)}`;
    const destination = `Destination ${"d".repeat(200)}`;
    const originId = "11111111-1111-4111-8111-111111111111";
    const destinationId = "22222222-2222-4222-8222-222222222222";
    const fake = typedPageRpc({
      pages: [
        { id: originId, displayName: origin, pageType: "CLASS" },
        { id: destinationId, displayName: destination, pageType: "CLASS" },
      ],
    });
    renderWithProviders(
      <TypedPageDetails
        page={create(PageSchema, {
          pageType: "RELATIONSHIP",
          origin: `pages/${originId}`,
          destination: `pages/${destinationId}`,
        })}
        onPreview={() => {}}
      />,
      { rpc: { pages: fake.pages } },
    );
    for (const [label, name] of [
      ["Origin", origin],
      ["Destination", destination],
    ]) {
      const button = await screen.findByRole("button", { name });
      const value = screen.getByText(label, {
        selector: "dt",
      }).nextElementSibling;
      expect(value).toContainElement(button);
      expect(button).toHaveClass(
        "text-left",
        "whitespace-normal",
        "[overflow-wrap:anywhere]",
      );
      expect(button.parentElement).toHaveClass(
        "min-w-0",
        "max-w-full",
        "items-start",
      );
      expect(button).not.toHaveClass("break-words");
    }
  });

  it("uses a class ID when its display name is empty", async () => {
    const id = "11111111-1111-4111-8111-111111111111";
    const fake = typedPageRpc({
      pages: [{ id, displayName: "", pageType: "CLASS" }],
    });
    renderWithProviders(
      <TypedPageDetails
        page={create(PageSchema, {
          pageType: "PROPERTY",
          datatype: "STRING",
          appliesTo: `pages/${id}`,
        })}
        onPreview={() => {}}
      />,
      { rpc: { pages: fake.pages } },
    );
    expect(await screen.findByRole("button", { name: id })).toBeInTheDocument();
  });
});
