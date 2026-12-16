import { expect, it } from "vitest";
import { render, screen } from "@testing-library/react";
import { Link } from "@/test/tanstack-router-mock";

it("Link encodes search values and omits undefined values", () => {
  render(
    <Link
      to="/pages/new"
      search={{ fromSnippet: "travel policy&rules", unused: undefined }}
    >
      Start page
    </Link>,
  );
  expect(screen.getByRole("link", { name: "Start page" })).toHaveAttribute(
    "href",
    "/pages/new?fromSnippet=travel+policy%26rules",
  );
});
