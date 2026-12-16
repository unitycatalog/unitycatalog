import { describe, expect, it, vi } from "vitest";
import { screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { create } from "@bufbuild/protobuf";
import { Code, ConnectError } from "@connectrpc/connect";
import { DomainSchema } from "@/gen/uc/v1/domain_pb";
import { PAGE_BODY_MAX_BYTES } from "@/lib/limits";
import { renderWithProviders } from "@/test/providers";
import { typedPageRpc } from "@/test/typedPageFakes";
import PageEditor, { type PageValues } from "@/components/PageEditor";

vi.mock("@tanstack/react-router", () => import("@/test/tanstack-router-mock"));

const domains = [
  create(DomainSchema, { name: "domains/finance", domainId: "finance" }),
];
const baseValues: PageValues = {
  displayName: "Travel policy",
  description: "",
  synonyms: [],
  body: "",
  domain: "domains/finance",
  pageType: "DEFAULT",
};

function renderEditor(values: Partial<PageValues> = {}, mode = "create") {
  const onSave = vi.fn(() => Promise.resolve());
  renderWithProviders(
    <PageEditor
      initialValues={{ ...baseValues, ...values }}
      domains={domains}
      mode={mode as "create" | "edit"}
      onSave={onSave}
    />,
    {
      rpc: {
        pages: typedPageRpc({
          pages: [
            { id: "customer-a", displayName: "Customer", pageType: "CLASS" },
          ],
        }).pages,
      },
    },
  );
  return onSave;
}

// A supplementary character is two UTF-16 units on the server, so code-point
// counts understate the length the server enforces.
const astral = String.fromCodePoint(0x1d54f); // "𝕏"

describe("PageEditor limits", () => {
  it("rejects a name of 150 supplementary characters (300 UTF-16 units)", () => {
    const onSave = renderEditor({ displayName: astral.repeat(150) });
    expect(screen.getByLabelText("Name")).toHaveAttribute(
      "aria-invalid",
      "true",
    );
    expect(
      screen.getByText("Name must be at most 200 characters."),
    ).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Save" })).toBeDisabled();
    expect(onSave).not.toHaveBeenCalled();
  });

  it("accepts a name of 100 supplementary characters (200 UTF-16 units)", () => {
    renderEditor({ displayName: astral.repeat(100) });
    expect(screen.getByLabelText("Name")).toHaveAttribute(
      "aria-invalid",
      "false",
    );
    expect(screen.getByRole("button", { name: "Save" })).toBeEnabled();
  });

  it("rejects a body one UTF-8 byte over 1 MiB", () => {
    // '€' is 3 bytes in UTF-8.
    const bytesPerChar = 3;
    const maxChars = Math.floor(PAGE_BODY_MAX_BYTES / bytesPerChar);
    const onSave = renderEditor({ body: "€".repeat(maxChars + 1) });
    expect(screen.getByLabelText("Body")).toHaveAttribute(
      "aria-invalid",
      "true",
    );
    expect(
      screen.getByText("Body must be at most 1 MiB of UTF-8."),
    ).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Save" })).toBeDisabled();
    expect(onSave).not.toHaveBeenCalled();
  });

  it("accepts a body of exactly at most 1 MiB of UTF-8", () => {
    const bytesPerChar = 3;
    const maxChars = Math.floor(PAGE_BODY_MAX_BYTES / bytesPerChar);
    renderEditor({ body: "€".repeat(maxChars) });
    expect(screen.getByRole("button", { name: "Save" })).toBeEnabled();
    expect(
      screen.queryByText("Body must be at most 1 MiB of UTF-8."),
    ).not.toBeInTheDocument();
  });

  it("caps a long body textarea and keeps Save available", () => {
    renderEditor({ body: "x".repeat(32 * 1024) });
    expect(screen.getByLabelText("Body")).toHaveClass(
      "max-h-96",
      "overflow-y-auto",
    );
    expect(screen.getByRole("button", { name: "Save" })).toBeEnabled();
  });

  it("rejects a 201-unit synonym with its own message", () => {
    renderEditor({ synonyms: ["fine", "x".repeat(201)] });
    expect(
      screen.getByText("Each synonym must be at most 200 characters."),
    ).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Save" })).toBeDisabled();
  });

  it("still rejects more than 50 synonyms", () => {
    renderEditor({ synonyms: Array.from({ length: 51 }, (_, i) => `${i}`) });
    expect(screen.getByText("Use at most 50 synonyms.")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Save" })).toBeDisabled();
  });
});

it("round-trips commas inside one synonym", async () => {
  const onSave = renderEditor({ synonyms: ["North, South", "Trips"] });
  expect(screen.getByLabelText("Synonyms (one per line)")).toHaveValue(
    "North, South\nTrips",
  );
  await userEvent.click(screen.getByRole("button", { name: "Save" }));
  await waitFor(() => expect(onSave).toHaveBeenCalledOnce());
  expect(onSave.mock.calls[0][0]).toMatchObject({
    synonyms: ["North, South", "Trips"],
  });
});

describe("PageEditor server validation errors", () => {
  it.each([
    "Invalid update_mask field: page_type",
    "datatype is only allowed for PROPERTY pages",
    "description is required for a CLASS page",
    "column must name an unambiguous table column",
    "axioms must be at most 64 KiB in UTF-8",
  ])("shows the exact server message: %s", async (message) => {
    renderWithProviders(
      <PageEditor
        initialValues={baseValues}
        mode="edit"
        onSave={() =>
          Promise.reject(new ConnectError(message, Code.InvalidArgument))
        }
      />,
    );
    await userEvent.click(screen.getByRole("button", { name: "Save" }));
    expect(await screen.findByRole("alert")).toHaveTextContent(message);
  });
});

describe("PageEditor typed pages", () => {
  const save = () => screen.getByRole("button", { name: "Save" });

  it("blocks a Class with a blank description and allows one with a description", async () => {
    renderEditor({ pageType: "CLASS", description: " " });
    expect(save()).toBeDisabled();
    await userEvent.type(screen.getByLabelText("Description"), "A buyer.");
    expect(save()).toBeEnabled();
  });

  it.each(["DEFAULT", "PROPERTY", "RELATIONSHIP"])(
    "keeps the description of a %s page optional",
    (pageType) => {
      renderEditor({
        pageType,
        datatype: "STRING",
        appliesTo: "pages/customer-a",
        origin: "pages/customer-a",
        destination: "pages/customer-a",
      });
      expect(save()).toBeEnabled();
    },
  );

  it("blocks a Property without a datatype or class", () => {
    renderEditor({ pageType: "PROPERTY", appliesTo: "pages/customer-a" });
    expect(save()).toBeDisabled();
  });

  it("blocks a Relationship without both endpoints", () => {
    renderEditor({ pageType: "RELATIONSHIP", origin: "pages/customer-a" });
    expect(save()).toBeDisabled();
  });

  const relationship = {
    pageType: "RELATIONSHIP",
    origin: "pages/customer-a",
    destination: "pages/customer-a",
  };

  it("accepts axioms of exactly 65,536 UTF-8 bytes", () => {
    // 21,845 euro signs are 65,535 bytes; one ASCII byte reaches the cap.
    renderEditor({ ...relationship, axioms: "€".repeat(21845) + "a" });
    expect(save()).toBeEnabled();
  });

  it("blocks axioms one UTF-8 byte over the cap, with its own message", () => {
    renderEditor({ ...relationship, axioms: "€".repeat(21845) + "aa" });
    expect(save()).toBeDisabled();
    expect(
      screen.getByText("Axioms must be at most 65,536 bytes of UTF-8."),
    ).toBeInTheDocument();
  });

  it("ignores a second submit while a save is pending", async () => {
    let finish!: () => void;
    const onSave = vi.fn(
      () =>
        new Promise<void>((resolve) => {
          finish = resolve;
        }),
    );
    renderWithProviders(
      <PageEditor
        initialValues={baseValues}
        domains={domains}
        mode="create"
        onSave={onSave}
      />,
    );
    await userEvent.click(save());
    await waitFor(() => expect(save()).toBeDisabled());
    expect(save()).toHaveAttribute("aria-busy", "true");
    expect(onSave).toHaveBeenCalledTimes(1);
    finish();
    await waitFor(() => expect(save()).toBeEnabled());
  });
});

// An applies_to, origin or destination is required on write but can be absent
// on read: the target is unreadable, pending or dropped. A saved page the
// caller cannot resolve stays editable, and the absent reference is never a
// user clear.
describe("PageEditor absent references on read", () => {
  const save = () => screen.getByRole("button", { name: "Save" });

  it("saves a description change of a Property whose class is absent", async () => {
    const onSave = renderEditor(
      { pageType: "PROPERTY", datatype: "STRING", description: "Saved." },
      "edit",
    );
    expect(save()).toBeEnabled();
    await userEvent.type(screen.getByLabelText("Description"), " Edited.");
    await userEvent.click(save());
    await waitFor(() => expect(onSave).toHaveBeenCalledTimes(1));
    expect((onSave.mock.calls[0][0] as PageValues).appliesTo).toBeUndefined();
  });

  it("shows Unavailable class for an absent applies-to", () => {
    renderEditor({ pageType: "PROPERTY", datatype: "STRING" }, "edit");
    expect(
      screen.getByRole("combobox", { name: "Applies to" }),
    ).toHaveTextContent("Unavailable class");
  });

  it("saves a description change of a Relationship whose endpoints are absent", async () => {
    const onSave = renderEditor({ pageType: "RELATIONSHIP" }, "edit");
    expect(save()).toBeEnabled();
    await userEvent.click(save());
    await waitFor(() => expect(onSave).toHaveBeenCalledTimes(1));
    const values = onSave.mock.calls[0][0] as PageValues;
    expect(values.origin).toBeUndefined();
    expect(values.destination).toBeUndefined();
  });

  it("shows Unavailable class for absent endpoints", () => {
    renderEditor({ pageType: "RELATIONSHIP" }, "edit");
    expect(screen.getByRole("combobox", { name: "Origin" })).toHaveTextContent(
      "Unavailable class",
    );
    expect(
      screen.getByRole("combobox", { name: "Destination" }),
    ).toHaveTextContent("Unavailable class");
  });

  it("still blocks a new Property without a class", () => {
    renderEditor({ pageType: "PROPERTY", datatype: "STRING" }, "create");
    expect(save()).toBeDisabled();
  });
});

describe("PageEditor fixed type", () => {
  // The fixed type is the type for validation and for the request, so a
  // Default starting value must not let a Property save without its fields.
  it("validates and sends the fixed type, not the starting one", async () => {
    const onSave = vi.fn(() => Promise.resolve());
    renderWithProviders(
      <PageEditor
        initialValues={{ ...baseValues, displayName: "Email" }}
        mode="create"
        fixedType="PROPERTY"
        onSave={onSave}
      />,
      {
        rpc: {
          pages: typedPageRpc({
            pages: [
              { id: "customer-a", displayName: "Customer", pageType: "CLASS" },
            ],
          }).pages,
        },
      },
    );
    expect(screen.getByRole("combobox", { name: "Type" })).toHaveTextContent(
      "Property",
    );
    const save = screen.getByRole("button", { name: "Save" });
    expect(save).toBeDisabled();

    await userEvent.click(screen.getByRole("combobox", { name: "Datatype" }));
    await userEvent.click(
      await screen.findByRole("option", { name: "String" }),
    );
    await userEvent.click(screen.getByRole("combobox", { name: "Applies to" }));
    await userEvent.click(
      await screen.findByRole("option", { name: "Customer · finance" }),
    );
    await waitFor(() => expect(save).toBeEnabled());
    await userEvent.click(save);
    await waitFor(() => expect(onSave).toHaveBeenCalledOnce());
    expect(onSave.mock.calls[0][0]).toMatchObject({ pageType: "PROPERTY" });
  });
});
