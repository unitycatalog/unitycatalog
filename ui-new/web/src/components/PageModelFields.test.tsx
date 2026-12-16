import { useState } from "react";
import { describe, expect, it, vi } from "vitest";
import { screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { Code, ConnectError } from "@connectrpc/connect";
import { renderWithProviders, type RpcHandlers } from "@/test/providers";
import {
  typedPageRpc,
  type FakeLink,
  type FakePage,
} from "@/test/typedPageFakes";
import PageModelFields from "@/components/PageModelFields";
import type { PageValues } from "@/lib/typedPages";

vi.mock("@tanstack/react-router", () => import("@/test/tanstack-router-mock"));

const base: PageValues = {
  displayName: "Email",
  description: "",
  synonyms: [],
  body: "",
  domain: "domains/finance",
  pageType: "DEFAULT",
};

const customer: FakePage = {
  id: "customer-a",
  displayName: "Customer",
  pageType: "CLASS",
  description: "A buyer.",
};
const supplier: FakePage = {
  id: "supplier",
  displayName: "Supplier",
  pageType: "CLASS",
  description: "A seller.",
};
const tableLink = {
  pageId: "customer-a",
  category: "DATA_MAPPING",
  assetType: "ASSET_TYPE_UC_TABLE",
  assetId: "main.finance.customers",
} as const;
const nonTableLink = {
  pageId: "customer-a",
  category: "DATA_MAPPING",
  assetType: "ASSET_TYPE_EXTERNAL_URL",
  assetId: "https://example.org/score",
} as const;
const supplierLink: FakeLink = {
  pageId: "supplier",
  category: "DATA_MAPPING",
  assetType: "ASSET_TYPE_UC_TABLE",
  assetId: "main.finance.suppliers",
};

const columnsRpc: RpcHandlers["tables"] = {
  getTable: () => ({
    table: {
      columns: [
        { name: "email", typeText: "STRING" },
        { name: "id", typeText: "BIGINT" },
      ],
    },
  }),
};

function renderFields({
  start = {},
  mode = "create",
  fixedType,
  disabled = false,
  links = [supplierLink, tableLink, nonTableLink],
  rpc = {},
}: {
  start?: Partial<PageValues>;
  mode?: "create" | "edit";
  fixedType?: "PROPERTY" | "RELATIONSHIP";
  disabled?: boolean;
  links?: FakeLink[];
  rpc?: RpcHandlers;
} = {}) {
  const fake = typedPageRpc({ pages: [customer, supplier], links });
  const onChange = vi.fn();
  function Harness() {
    const [values, setValues] = useState<PageValues>({ ...base, ...start });
    return (
      <PageModelFields
        values={values}
        onChange={(next) => {
          onChange(next);
          setValues(next);
        }}
        mode={mode}
        fixedType={fixedType}
        disabled={disabled}
      />
    );
  }
  renderWithProviders(<Harness />, {
    rpc: {
      ...rpc,
      pages: { ...fake.pages, ...rpc.pages },
      tables: rpc.tables ?? columnsRpc,
    },
  });
  return { onChange };
}

async function choose(name: string, option: string) {
  await userEvent.click(screen.getByRole("combobox", { name }));
  await userEvent.click(await screen.findByRole("option", { name: option }));
}

describe("create modeling controls", () => {
  it("hides the type until Advanced modeling is on, and then shows Default", async () => {
    renderFields();
    expect(screen.queryByRole("combobox", { name: "Type" })).toBeNull();
    await userEvent.click(
      screen.getByRole("checkbox", { name: "Advanced modeling" }),
    );
    expect(screen.getByRole("combobox", { name: "Type" })).toHaveTextContent(
      "Default",
    );
  });

  it("disables turning Advanced modeling off while a typed page is chosen", () => {
    renderFields({ start: { pageType: "PROPERTY" } });
    const toggle = screen.getByRole("checkbox", { name: "Advanced modeling" });
    expect(toggle).toBeChecked();
    expect(toggle).toBeDisabled();
    expect(
      screen.getByText(
        "Set the type to Default to turn off advanced modeling.",
      ),
    ).toBeInTheDocument();
  });

  it("clears the fields of the old type when the type changes", async () => {
    const { onChange } = renderFields({
      start: {
        pageType: "PROPERTY",
        datatype: "STRING",
        appliesTo: "pages/customer-a",
        dataMapping: {
          assetType: "ASSET_TYPE_UC_TABLE",
          assetId: "main.finance.customers",
        },
        column: "email",
      },
    });
    await choose("Type", "Relationship");
    const next = onChange.mock.calls.at(-1)?.[0] as PageValues;
    expect(next.pageType).toBe("RELATIONSHIP");
    expect(next).toMatchObject({
      datatype: undefined,
      appliesTo: undefined,
      dataMapping: undefined,
      column: undefined,
    });
    expect(next.displayName).toBe("Email");
  });

  it("explains that a Class needs its data mappings saved first", () => {
    renderFields({ start: { pageType: "CLASS" } });
    expect(
      screen.getByText("Save the class to add data mappings."),
    ).toBeInTheDocument();
  });
});

describe("edit modeling controls", () => {
  it("shows the saved type disabled with the lock explanation", () => {
    renderFields({
      mode: "edit",
      start: { pageType: "PROPERTY", datatype: "STRING" },
    });
    expect(screen.getByRole("combobox", { name: "Type" })).toBeDisabled();
    expect(screen.getByRole("combobox", { name: "Type" })).toHaveTextContent(
      "Property",
    );
    expect(
      screen.getByText("Type cannot be changed after the page is saved."),
    ).toBeInTheDocument();
  });

  it("keeps an unknown type visible, unchanged, with no editable model fields", () => {
    const { onChange } = renderFields({
      mode: "edit",
      start: { pageType: "FUTURE_KIND", datatype: "STRING" },
    });
    expect(screen.getByRole("combobox", { name: "Type" })).toHaveTextContent(
      "FUTURE_KIND",
    );
    expect(screen.queryByRole("combobox", { name: "Datatype" })).toBeNull();
    expect(
      screen.getByText("This version cannot edit the model of this page type."),
    ).toBeInTheDocument();
    expect(onChange).not.toHaveBeenCalled();
  });
});

describe("property fields", () => {
  it("guides an empty property through required modeling choices", () => {
    renderFields({ start: { pageType: "PROPERTY" } });
    expect(
      screen.getByRole("combobox", { name: "Datatype" }),
    ).toHaveTextContent("Select a datatype");
    expect(
      screen.getByRole("combobox", { name: "Applies to" }),
    ).toHaveTextContent("Select a class");
    expect(
      screen.getByRole("combobox", { name: "Data mapping" }),
    ).toHaveTextContent("Select a table");
    expect(
      screen.getByRole("combobox", { name: "Data mapping" }),
    ).toBeDisabled();
    expect(
      screen.getByRole("combobox", { name: "Column mapping" }),
    ).toHaveTextContent("Select a column");
    expect(
      screen.getByRole("combobox", { name: "Column mapping" }),
    ).toBeDisabled();
    expect(
      screen.getByText("Choose a class before selecting a data mapping."),
    ).toBeInTheDocument();
    expect(
      screen.getByText("Choose a data mapping before selecting a column."),
    ).toBeInTheDocument();
  });

  it("guides an empty relationship through class and cardinality choices", async () => {
    renderFields({ start: { pageType: "RELATIONSHIP" } });
    expect(screen.getByRole("combobox", { name: "Origin" })).toHaveTextContent(
      "Select a class",
    );
    expect(
      screen.getByRole("combobox", { name: "Destination" }),
    ).toHaveTextContent("Select a class");
    await userEvent.click(screen.getByText("Advanced"));
    expect(
      screen.getByRole("combobox", { name: "Cardinality" }),
    ).toHaveTextContent("Select a cardinality");
    expect(
      screen.getByText("Choose how many instances can be connected."),
    ).toBeInTheDocument();
  });

  it("distinguishes same-named classes by domain in class fields", async () => {
    const classes = typedPageRpc({
      pages: [
        customer,
        { ...customer, id: "customer-b", domain: "domains/sales" },
      ],
    });
    const { onChange } = renderFields({
      start: { pageType: "PROPERTY" },
      rpc: { pages: classes.pages },
    });
    await userEvent.click(screen.getByRole("combobox", { name: "Applies to" }));
    expect(
      await screen.findByRole("option", { name: "Customer · finance" }),
    ).toBeInTheDocument();
    await userEvent.click(
      screen.getByRole("option", { name: "Customer · sales" }),
    );
    expect(onChange.mock.calls.at(-1)?.[0]).toMatchObject({
      appliesTo: "pages/customer-b",
    });
  });

  it("lists only class pages in Applies to and resets the mapping and column on change", async () => {
    const { onChange } = renderFields({
      start: {
        pageType: "PROPERTY",
        datatype: "STRING",
        appliesTo: "pages/customer-a",
        dataMapping: {
          assetType: "ASSET_TYPE_UC_TABLE",
          assetId: "main.finance.customers",
        },
        column: "email",
      },
    });
    await choose("Applies to", "Supplier · finance");
    expect(onChange.mock.calls.at(-1)?.[0]).toMatchObject({
      appliesTo: "pages/supplier",
      dataMapping: undefined,
      column: undefined,
    });
  });

  it("offers only the class's own data mappings, plus none", async () => {
    renderFields({
      start: {
        pageType: "PROPERTY",
        datatype: "STRING",
        appliesTo: "pages/customer-a",
      },
    });
    await userEvent.click(
      screen.getByRole("combobox", { name: "Data mapping" }),
    );
    const options = await screen.findAllByRole("option");
    expect(options.map((option) => option.textContent)).toEqual([
      "No data mapping",
      "main.finance.customers",
    ]);
  });

  it("enables column selection after choosing a table and clears it when the mapping is removed", async () => {
    const { onChange } = renderFields({
      start: { pageType: "PROPERTY", appliesTo: "pages/customer-a" },
    });
    await waitFor(() =>
      expect(
        screen.getByRole("combobox", { name: "Data mapping" }),
      ).toBeEnabled(),
    );
    await choose("Data mapping", "main.finance.customers");
    expect(onChange.mock.calls.at(-1)?.[0]).toMatchObject({
      dataMapping: {
        assetType: "ASSET_TYPE_UC_TABLE",
        assetId: "main.finance.customers",
      },
    });
    await waitFor(() =>
      expect(
        screen.getByRole("combobox", { name: "Column mapping" }),
      ).toBeEnabled(),
    );
    await choose("Column mapping", "email");
    await choose("Data mapping", "No data mapping");
    expect(onChange.mock.calls.at(-1)?.[0]).toMatchObject({
      dataMapping: undefined,
      column: undefined,
    });
    expect(
      screen.getByRole("combobox", { name: "Column mapping" }),
    ).toBeDisabled();
  });

  it("chooses a real column of the selected table, or none", async () => {
    const { onChange } = renderFields({
      start: {
        pageType: "PROPERTY",
        datatype: "STRING",
        appliesTo: "pages/customer-a",
        dataMapping: {
          assetType: "ASSET_TYPE_UC_TABLE",
          assetId: "main.finance.customers",
        },
      },
    });
    await userEvent.click(
      screen.getByRole("combobox", { name: "Column mapping" }),
    );
    const options = await screen.findAllByRole("option");
    expect(options.map((option) => option.textContent)).toEqual([
      "No column",
      "email",
      "id",
    ]);
    await userEvent.click(screen.getByRole("option", { name: "id" }));
    expect(onChange.mock.calls.at(-1)?.[0]).toMatchObject({ column: "id" });
  });

  it("keeps a mapping whose link cannot be read selected and sends nothing on mount", async () => {
    const { onChange } = renderFields({
      start: {
        pageType: "PROPERTY",
        datatype: "STRING",
        appliesTo: "pages/customer-a",
        dataMapping: {
          assetType: "ASSET_TYPE_UC_TABLE",
          assetId: "main.finance.customers",
        },
      },
      rpc: {
        pages: {
          listPageAssetLinks: () => {
            throw new ConnectError("denied", Code.PermissionDenied);
          },
        },
      },
    });
    await waitFor(() =>
      expect(
        screen.getByRole("combobox", { name: "Data mapping" }),
      ).toHaveTextContent("main.finance.customers"),
    );
    expect(
      screen.getByText("Data mappings could not be loaded."),
    ).toBeInTheDocument();
    expect(onChange).not.toHaveBeenCalled();
  });
});

describe("edit class picker unavailable entry", () => {
  it("offers no Unavailable class entry while a saved applies-to is present", async () => {
    renderFields({
      mode: "edit",
      start: {
        pageType: "PROPERTY",
        datatype: "STRING",
        appliesTo: "pages/customer-a",
      },
    });
    await userEvent.click(screen.getByRole("combobox", { name: "Applies to" }));
    expect(
      await screen.findByRole("option", { name: "Customer · finance" }),
    ).toBeInTheDocument();
    expect(
      screen.queryByRole("option", { name: "Unavailable class" }),
    ).toBeNull();
  });

  it("offers a disabled Unavailable class entry for an absent applies-to", async () => {
    renderFields({
      mode: "edit",
      start: { pageType: "PROPERTY", datatype: "STRING" },
    });
    await userEvent.click(screen.getByRole("combobox", { name: "Applies to" }));
    const option = await screen.findByRole("option", {
      name: "Unavailable class",
    });
    expect(option).toHaveAttribute("aria-disabled", "true");
    expect(
      screen.getByRole("option", { name: "Customer · finance" }),
    ).toBeInTheDocument();
  });

  it("offers no Unavailable class entries while both saved endpoints are present", async () => {
    renderFields({
      mode: "edit",
      start: {
        pageType: "RELATIONSHIP",
        origin: "pages/customer-a",
        destination: "pages/supplier",
      },
    });
    await userEvent.click(screen.getByRole("combobox", { name: "Origin" }));
    expect(
      await screen.findByRole("option", { name: "Customer · finance" }),
    ).toBeInTheDocument();
    expect(
      screen.queryByRole("option", { name: "Unavailable class" }),
    ).toBeNull();
    await userEvent.keyboard("{Escape}");
    await userEvent.click(
      screen.getByRole("combobox", { name: "Destination" }),
    );
    expect(
      await screen.findByRole("option", { name: "Supplier · finance" }),
    ).toBeInTheDocument();
    expect(
      screen.queryByRole("option", { name: "Unavailable class" }),
    ).toBeNull();
  });

  it("offers a disabled Unavailable class entry for each absent endpoint", async () => {
    renderFields({ mode: "edit", start: { pageType: "RELATIONSHIP" } });
    await userEvent.click(screen.getByRole("combobox", { name: "Origin" }));
    expect(
      await screen.findByRole("option", { name: "Unavailable class" }),
    ).toHaveAttribute("aria-disabled", "true");
    await userEvent.keyboard("{Escape}");
    await userEvent.click(
      screen.getByRole("combobox", { name: "Destination" }),
    );
    expect(
      await screen.findByRole("option", { name: "Unavailable class" }),
    ).toHaveAttribute("aria-disabled", "true");
    expect(
      screen.getByRole("option", { name: "Customer · finance" }),
    ).toBeInTheDocument();
  });
});

describe("relationship fields", () => {
  it("selects both endpoints and keeps cardinality under Advanced", async () => {
    renderFields({ start: { pageType: "RELATIONSHIP" } });
    await choose("Origin", "Customer · finance");
    await choose("Destination", "Supplier · finance");
    const advanced = screen.getByText("Advanced").closest("details");
    expect(advanced).not.toBeNull();
    await choose("Cardinality", "Many to one");
    expect(
      within(advanced!).getByRole("combobox", { name: "Cardinality" }),
    ).toHaveTextContent("Many to one");
  });

  it("reports axioms over 65,536 UTF-8 bytes without editing the text", async () => {
    renderFields({
      start: {
        pageType: "RELATIONSHIP",
        origin: "pages/customer-a",
        destination: "pages/supplier",
        axioms: "€".repeat(21846),
      },
    });
    const axioms = screen.getByLabelText("Axioms");
    expect(axioms).toHaveAttribute("aria-invalid", "true");
    expect(
      screen.getByText("Axioms must be at most 65,536 bytes of UTF-8."),
    ).toBeInTheDocument();
    expect(axioms).toHaveValue("€".repeat(21846));
  });
});
