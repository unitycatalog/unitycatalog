import { describe, expect, it, vi } from "vitest";
import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import PageTypeFilter from "@/components/PageTypeFilter";

describe("PageTypeFilter", () => {
  it("page_type_filter_offers_all_four_types", () => {
    render(<PageTypeFilter onChange={vi.fn()} />);
    const group = screen.getByRole("group", { name: "Type" });
    expect(group).toBeInTheDocument();
    for (const label of [
      "All",
      "Default",
      "Class",
      "Property",
      "Relationship",
    ]) {
      expect(screen.getByRole("button", { name: label })).toBeInTheDocument();
    }
    expect(screen.getByRole("button", { name: "All" })).toHaveAttribute(
      "aria-pressed",
      "true",
    );
    expect(screen.getByRole("button", { name: "Class" })).toHaveAttribute(
      "aria-pressed",
      "false",
    );
  });

  it("does not offer an unknown type chip and can clear the value", async () => {
    const onChange = vi.fn();
    render(<PageTypeFilter value="FUTURE_KIND" onChange={onChange} />);
    expect(
      screen.queryByRole("button", { name: "FUTURE_KIND" }),
    ).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: "All" })).toHaveAttribute(
      "aria-pressed",
      "false",
    );
    await userEvent.click(screen.getByRole("button", { name: "All" }));
    expect(onChange).toHaveBeenLastCalledWith(undefined);
  });

  it("known_type_chip_marks_the_active_type", () => {
    render(<PageTypeFilter value="RELATIONSHIP" onChange={vi.fn()} />);
    expect(
      screen.getByRole("button", { name: "Relationship" }),
    ).toHaveAttribute("aria-pressed", "true");
    expect(screen.getByRole("button", { name: "Class" })).toHaveAttribute(
      "aria-pressed",
      "false",
    );
    expect(
      screen.queryByRole("button", { name: "RELATIONSHIP" }),
    ).not.toBeInTheDocument();
  });

  it("page_type_chips_are_keyboard_operable", async () => {
    const onChange = vi.fn();
    render(<PageTypeFilter onChange={onChange} />);
    await userEvent.tab();
    expect(screen.getByRole("button", { name: "All" })).toHaveFocus();
    await userEvent.tab();
    expect(screen.getByRole("button", { name: "Default" })).toHaveFocus();
    await userEvent.keyboard("{Enter}");
    expect(onChange).toHaveBeenLastCalledWith("DEFAULT");
    await userEvent.tab();
    expect(screen.getByRole("button", { name: "Class" })).toHaveFocus();
    await userEvent.keyboard(" ");
    expect(onChange).toHaveBeenLastCalledWith("CLASS");
  });
});
