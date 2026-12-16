import { describe, expect, it } from "vitest";
import { create, toJson } from "@bufbuild/protobuf";
import { Code, ConnectError } from "@connectrpc/connect";
import {
  CreatePageRequestSchema,
  PageSchema,
  PageSummarySchema,
  UpdatePageRequestSchema,
  type PageSummary,
} from "@/gen/uc/v1/page_pb";
import {
  CLASS_RELATION_CATEGORIES,
  DATA_MAPPING_CATEGORY,
  KNOWN_PAGE_TYPES,
  PROPERTY_DATATYPES,
  RELATIONSHIP_CARDINALITIES,
  RELATIONSHIP_RELATION_CATEGORIES,
  cardinalityLabel,
  compareProperties,
  createPageInput,
  datatypeLabel,
  mappingColumnLabel,
  pageContextLabel,
  pageCollisionMessage,
  pageIdOf,
  pageToValues,
  pageTypeLabel,
  relationCategoryLabel,
  typedFieldsValid,
  updatePageInput,
  withPageType,
  type PageType,
  type PageValues,
} from "@/lib/typedPages";

const property = (name: string, displayName: string) =>
  create(PageSummarySchema, { name, displayName, domain: "domains/finance" });

describe("page collision messages", () => {
  const collision = new ConnectError("collision", Code.AlreadyExists);
  const classes = new Map([
    ["pages/a", "Customer"],
    ["pages/b", "Order"],
  ]);
  const property = {
    pageType: "PROPERTY",
    displayName: " Email ",
    appliesTo: "pages/a",
  };
  const relationship = {
    pageType: "RELATIONSHIP",
    displayName: "Placed",
    origin: "pages/a",
    destination: "pages/b",
  };

  it("uses the readable class names and the submitted name", () => {
    expect(pageCollisionMessage(collision, property, classes)).toBe(
      "Customer already has a property named Email.",
    );
    expect(pageCollisionMessage(collision, relationship, classes)).toBe(
      "Customer → Order already has a relationship named Placed.",
    );
  });

  it("leaves unrecognized or incomplete errors to the server message", () => {
    expect(
      pageCollisionMessage(new Error("failure"), property, classes),
    ).toBeUndefined();
    expect(
      pageCollisionMessage(
        new ConnectError("failure", Code.Unavailable),
        property,
        classes,
      ),
    ).toBeUndefined();
    expect(
      pageCollisionMessage(collision, property, undefined),
    ).toBeUndefined();
    expect(
      pageCollisionMessage(
        collision,
        { ...property, appliesTo: undefined },
        classes,
      ),
    ).toBeUndefined();
    expect(
      pageCollisionMessage(
        collision,
        { ...property, appliesTo: "pages/hidden" },
        classes,
      ),
    ).toBeUndefined();
    expect(
      pageCollisionMessage(
        collision,
        { ...relationship, origin: undefined },
        classes,
      ),
    ).toBeUndefined();
    expect(
      pageCollisionMessage(
        collision,
        { ...relationship, destination: "pages/hidden" },
        classes,
      ),
    ).toBeUndefined();
    expect(
      pageCollisionMessage(
        collision,
        { ...property, pageType: "CLASS" },
        classes,
      ),
    ).toBeUndefined();
  });
});

describe("typed page vocabularies", () => {
  it("lists the published values, each once", () => {
    expect(KNOWN_PAGE_TYPES).toEqual([
      "DEFAULT",
      "CLASS",
      "PROPERTY",
      "RELATIONSHIP",
    ]);
    expect(PROPERTY_DATATYPES).toEqual([
      "STRING",
      "INT",
      "DECIMAL",
      "FLOAT",
      "BOOLEAN",
      "DATE",
      "DATETIME",
      "URI",
    ]);
    expect(RELATIONSHIP_CARDINALITIES).toEqual([
      "MANY_TO_ONE",
      "ONE_TO_ONE",
      "ONE_TO_MANY",
      "MANY_TO_MANY",
    ]);
  });

  it("names the link categories each page type may use", () => {
    expect(CLASS_RELATION_CATEGORIES).toEqual([
      "CHILD_OF",
      "EQUIVALENT_TO",
      "REPLACES",
    ]);
    expect(RELATIONSHIP_RELATION_CATEGORIES).toEqual([
      "CHILD_RELATIONSHIP_OF",
      "EQUIVALENT_RELATIONSHIP",
    ]);
    expect(DATA_MAPPING_CATEGORY).toBe("DATA_MAPPING");
  });

  it("accepts a future type value as a PageType", () => {
    const future: PageType = "FUTURE_KIND";
    expect(future).toBe("FUTURE_KIND");
  });
});

describe("typed page labels", () => {
  it.each([
    ["DEFAULT", "Default"],
    ["CLASS", "Class"],
    ["PROPERTY", "Property"],
    ["RELATIONSHIP", "Relationship"],
    ["FUTURE_KIND", "FUTURE_KIND"],
  ])("page type %j reads as %j", (value, label) => {
    expect(pageTypeLabel(value)).toBe(label);
  });

  it.each([
    ["STRING", "String"],
    ["INT", "Int"],
    ["DECIMAL", "Decimal"],
    ["FLOAT", "Float"],
    ["BOOLEAN", "Boolean"],
    ["DATE", "Date"],
    ["DATETIME", "DateTime"],
    ["URI", "URI"],
    [undefined, ""],
    ["DURATION", "DURATION"],
  ])("datatype %j reads as %j", (value, label) => {
    expect(datatypeLabel(value)).toBe(label);
  });

  it.each([
    ["MANY_TO_ONE", "Many to one"],
    ["ONE_TO_ONE", "One to one"],
    ["ONE_TO_MANY", "One to many"],
    ["MANY_TO_MANY", "Many to many"],
    [undefined, ""],
    ["MANY_TO_SOME", "MANY_TO_SOME"],
  ])("cardinality %j reads as %j", (value, label) => {
    expect(cardinalityLabel(value)).toBe(label);
  });
});

describe("pageIdOf", () => {
  it("returns the bare ID of a resource name, and passes a bare ID through", () => {
    expect(pageIdOf("pages/3f2a")).toBe("3f2a");
    expect(pageIdOf("3f2a")).toBe("3f2a");
  });
});

describe("mappingColumnLabel", () => {
  const table = {
    assetType: "ASSET_TYPE_UC_TABLE",
    assetId: "acme.sales.orders",
  };

  it("shows the column of a table mapping", () => {
    expect(mappingColumnLabel({ dataMapping: table, column: "amount" })).toBe(
      "amount",
    );
  });

  it("shows a dash for a table mapping with no column", () => {
    expect(mappingColumnLabel({ dataMapping: table, column: "" })).toBe("—");
  });

  it("shows a dash for no mapping, and never shows an omitted column", () => {
    expect(mappingColumnLabel({ column: "amount" })).toBe("—");
    expect(mappingColumnLabel({})).toBe("—");
  });
});

describe("compareProperties", () => {
  const unmapped = (name: string, displayName: string) =>
    property(name, displayName);
  const mapped = (name: string, displayName: string, assetId: string) =>
    create(PageSummarySchema, {
      name,
      displayName,
      domain: "domains/finance",
      dataMapping: { assetType: "ASSET_TYPE_UC_TABLE", assetId },
    });

  it("sorts mapped rows first by asset, then by display name and page name", () => {
    const pages = [
      unmapped("pages/u1", "Amount"),
      mapped("pages/m2", "Zone", "acme.sales.orders"),
      mapped("pages/m1", "Zone", "acme.sales.customers"),
      mapped("pages/m3", "Amount", "acme.sales.orders"),
      mapped("pages/m4", "Amount", "acme.sales.orders"),
      unmapped("pages/u0", "Basket"),
    ];
    const expected = [
      "pages/m1", // customers sorts before orders
      "pages/m3", // same asset: "Amount" before "Zone"
      "pages/m4", // equal asset and display name: by page name
      "pages/m2",
      "pages/u1", // unmapped rows last, by display name
      "pages/u0",
    ];
    expect([...pages].sort(compareProperties).map(({ name }) => name)).toEqual(
      expected,
    );
    expect(
      [...pages]
        .reverse()
        .sort(compareProperties)
        .map(({ name }) => name),
    ).toEqual(expected);
  });

  it("puts a mapped row before an unmapped row whatever their names", () => {
    const mappedRow = mapped("pages/p9", "Zone", "acme.sales.orders");
    const unmappedRow = unmapped("pages/p0", "Amount");
    expect(compareProperties(mappedRow, unmappedRow)).toBeLessThan(0);
    expect(compareProperties(unmappedRow, mappedRow)).toBeGreaterThan(0);
  });

  it("orders two mapped rows by asset name in both directions", () => {
    const customers = mapped("pages/c1", "Zone", "acme.sales.customers");
    const orders = mapped("pages/o1", "Zone", "acme.sales.orders");
    expect(compareProperties(orders, customers)).toBeGreaterThan(0);
    expect(compareProperties(customers, orders)).toBeLessThan(0);
  });
});

const astral = String.fromCodePoint(0x1d54f); // two UTF-16 units, four UTF-8 bytes
const euro = "€"; // three UTF-8 bytes, one UTF-16 unit

const defaults: PageValues = {
  displayName: "Email",
  description: "",
  synonyms: [],
  body: "",
  domain: "domains/finance",
  pageType: "DEFAULT",
};
const tableMapping = {
  assetType: "ASSET_TYPE_UC_TABLE",
  assetId: "main.finance.customers",
};
const pageOf = (fields: Record<string, unknown>) =>
  create(PageSchema, {
    name: "pages/email",
    domain: "domains/finance",
    displayName: "Email",
    ...fields,
  });
const createdJson = (values: PageValues) =>
  toJson(
    CreatePageRequestSchema,
    create(CreatePageRequestSchema, createPageInput(values)),
  );
const updatedJson = (original: ReturnType<typeof pageOf>, values: PageValues) =>
  toJson(
    UpdatePageRequestSchema,
    create(UpdatePageRequestSchema, updatePageInput(original, values)),
  );

describe("typed page conversions", () => {
  it("pageToValues leaves a redacted mapping absent", () => {
    const values = pageToValues(
      pageOf({ pageType: "PROPERTY", datatype: "STRING" }),
    );
    expect(values.dataMapping).toBeUndefined();
    expect(values.column).toBeUndefined();
  });

  it("createPageInput omits the type and blank optionals for Default", () => {
    expect(createdJson(defaults)).toEqual({
      domain: "domains/finance",
      displayName: "Email",
    });
  });

  it("createPageInput serializes only the property fields of a property", () => {
    expect(
      createdJson({
        ...defaults,
        pageType: "PROPERTY",
        datatype: "STRING",
        appliesTo: "pages/customer-a",
        dataMapping: tableMapping,
        column: "email",
        origin: "pages/leftover",
        cardinality: "ONE_TO_ONE",
      }),
    ).toEqual({
      domain: "domains/finance",
      displayName: "Email",
      pageType: "PROPERTY",
      datatype: "STRING",
      appliesTo: "pages/customer-a",
      dataMapping: tableMapping,
      column: "email",
    });
  });

  it("createPageInput omits blank property fields and a column with no mapping", () => {
    expect(
      createdJson({
        ...defaults,
        pageType: "PROPERTY",
        datatype: "",
        appliesTo: "",
        column: "email",
      }),
    ).toEqual({
      domain: "domains/finance",
      displayName: "Email",
      pageType: "PROPERTY",
    });
  });

  it("createPageInput keeps a class description and sends no property fields", () => {
    expect(
      createdJson({
        ...defaults,
        pageType: "CLASS",
        description: "A buyer of goods.",
        datatype: "STRING",
      }),
    ).toEqual({
      domain: "domains/finance",
      displayName: "Email",
      pageType: "CLASS",
      description: "A buyer of goods.",
    });
  });

  it("createPageInput serializes relationship fields and omits empty optionals", () => {
    expect(
      createdJson({
        ...defaults,
        pageType: "RELATIONSHIP",
        origin: "pages/customer-a",
        destination: "pages/order",
        cardinality: "",
        axioms: "",
      }),
    ).toEqual({
      domain: "domains/finance",
      displayName: "Email",
      pageType: "RELATIONSHIP",
      origin: "pages/customer-a",
      destination: "pages/order",
    });
  });

  it("updatePageInput sends only changed fields, never the type or domain", () => {
    const original = pageOf({
      pageType: "PROPERTY",
      datatype: "STRING",
      appliesTo: "pages/customer-a",
      domain: "domains/finance",
    });
    const values = {
      ...pageToValues(original),
      displayName: "Customer email",
      domain: "domains/zebra",
    };
    expect(updatedJson(original, values)).toEqual({
      pageId: "email",
      displayName: "Customer email",
    });
  });

  it("updatePageInput clears a removed mapping and its column", () => {
    const original = pageOf({
      pageType: "PROPERTY",
      datatype: "STRING",
      appliesTo: "pages/customer-a",
      dataMapping: tableMapping,
      column: "email",
    });
    const values = {
      ...pageToValues(original),
      dataMapping: undefined,
      column: undefined,
    };
    expect(updatedJson(original, values)).toEqual({
      pageId: "email",
      clearFields: ["data_mapping", "column"],
    });
  });

  it("updates mapping and column together according to the selected values", () => {
    const original = pageOf({
      pageType: "PROPERTY",
      datatype: "STRING",
      appliesTo: "pages/customer-a",
      dataMapping: tableMapping,
      column: "email",
    });
    const before = pageToValues(original);
    const otherTable = { ...tableMapping, assetId: "main.finance.orders" };
    const cases: Array<[Partial<PageValues>, object]> = [
      [{ column: "contact" }, { pageId: "email", column: "contact" }],
      [{ column: undefined }, { pageId: "email", clearFields: ["column"] }],
      [
        { dataMapping: otherTable, column: "email" },
        { pageId: "email", dataMapping: otherTable, column: "email" },
      ],
      [
        { dataMapping: otherTable, column: undefined },
        { pageId: "email", dataMapping: otherTable, clearFields: ["column"] },
      ],
      [
        { dataMapping: undefined, column: undefined },
        { pageId: "email", clearFields: ["data_mapping", "column"] },
      ],
      [
        { dataMapping: undefined },
        { pageId: "email", clearFields: ["data_mapping", "column"] },
      ],
    ];
    for (const [change, expected] of cases) {
      expect(updatedJson(original, { ...before, ...change })).toEqual(expected);
    }
    const withoutColumn = pageOf({
      pageType: "PROPERTY",
      datatype: "STRING",
      appliesTo: "pages/customer-a",
      dataMapping: tableMapping,
    });
    expect(
      updatedJson(withoutColumn, {
        ...pageToValues(withoutColumn),
        dataMapping: otherTable,
      }),
    ).toEqual({ pageId: "email", dataMapping: otherTable });
  });

  it("updatePageInput leaves a mapping the server omitted alone", () => {
    const original = pageOf({
      pageType: "PROPERTY",
      datatype: "STRING",
      appliesTo: "pages/customer-a",
    });
    const values = { ...pageToValues(original), description: "Changed" };
    expect(updatedJson(original, values)).toEqual({
      pageId: "email",
      description: "Changed",
    });
  });

  it("updatePageInput never sends a reference that is absent on read", () => {
    const property = pageOf({ pageType: "PROPERTY", datatype: "STRING" });
    expect(
      updatedJson(property, {
        ...pageToValues(property),
        description: "Changed",
      }),
    ).toEqual({ pageId: "email", description: "Changed" });
    const relationship = pageOf({ pageType: "RELATIONSHIP" });
    expect(
      updatedJson(relationship, {
        ...pageToValues(relationship),
        description: "Changed",
      }),
    ).toEqual({ pageId: "email", description: "Changed" });
  });

  it("updatePageInput resets the mapping and column when the class changes", () => {
    const original = pageOf({
      pageType: "PROPERTY",
      datatype: "STRING",
      appliesTo: "pages/customer-a",
      dataMapping: tableMapping,
      column: "email",
    });
    const values = {
      ...pageToValues(original),
      appliesTo: "pages/supplier",
      dataMapping: undefined,
      column: undefined,
    };
    expect(updatedJson(original, values)).toEqual({
      pageId: "email",
      appliesTo: "pages/supplier",
      clearFields: ["data_mapping", "column"],
    });
  });

  it("updatePageInput clears emptied relationship cardinality and axioms", () => {
    const original = pageOf({
      pageType: "RELATIONSHIP",
      origin: "pages/customer-a",
      destination: "pages/order",
      cardinality: "MANY_TO_ONE",
      axioms: "uc:a uc:b .",
    });
    const values = {
      ...pageToValues(original),
      cardinality: undefined,
      axioms: "",
    };
    expect(updatedJson(original, values)).toEqual({
      pageId: "email",
      clearFields: ["cardinality", "axioms"],
    });
  });

  it("updatePageInput ignores typed fields on a page of another type", () => {
    const original = pageOf({ pageType: "DEFAULT" });
    const values = { ...pageToValues(original), datatype: "INT" };
    expect(updatedJson(original, values)).toEqual({
      pageId: "email",
      displayName: "Email",
    });
  });

  it("withPageType clears the fields of the type it leaves", () => {
    const property: PageValues = {
      ...defaults,
      pageType: "PROPERTY",
      description: "Kept",
      datatype: "STRING",
      appliesTo: "pages/customer-a",
      dataMapping: tableMapping,
      column: "email",
    };
    expect(withPageType(property, "RELATIONSHIP")).toEqual({
      ...defaults,
      pageType: "RELATIONSHIP",
      description: "Kept",
    });
  });
});

describe("typed page validity", () => {
  const relationship: PageValues = {
    ...defaults,
    pageType: "RELATIONSHIP",
    origin: "pages/customer-a",
    destination: "pages/order",
  };
  const property: PageValues = {
    ...defaults,
    pageType: "PROPERTY",
    datatype: "STRING",
    appliesTo: "pages/customer-a",
  };

  it.each([
    ["a Default page with no typed fields", defaults, true],
    [
      "a Class with a description",
      { ...defaults, pageType: "CLASS", description: "A buyer." },
      true,
    ],
    [
      "a Class with a blank description",
      { ...defaults, pageType: "CLASS", description: "  " },
      false,
    ],
    ["a Property with datatype and class", property, true],
    [
      "a Property without a datatype",
      { ...property, datatype: undefined },
      false,
    ],
    [
      "a Property without a class",
      { ...property, appliesTo: undefined },
      false,
    ],
    ["a Relationship with both endpoints", relationship, true],
    [
      "a Relationship without a destination",
      { ...relationship, destination: "" },
      false,
    ],
    [
      "a Relationship without an origin",
      { ...relationship, origin: undefined },
      false,
    ],
    [
      "a page of a type this version does not know",
      { ...defaults, pageType: "FUTURE" },
      true,
    ],
  ])("%s", (_, values, valid) => {
    expect(typedFieldsValid(values)).toBe(valid);
  });

  it("counts axioms in UTF-8 bytes, up to 65,536", () => {
    const atMax = (text: string) => ({ ...relationship, axioms: text });
    expect(typedFieldsValid(atMax("a".repeat(65536)))).toBe(true);
    expect(typedFieldsValid(atMax("a".repeat(65537)))).toBe(false);
    // 21,845 euro signs are 65,535 bytes, so one more ASCII byte fits.
    expect(typedFieldsValid(atMax(euro.repeat(21845) + "a"))).toBe(true);
    expect(typedFieldsValid(atMax(euro.repeat(21845) + "aa"))).toBe(false);
    // Fewer than 65,536 JS characters can still exceed the byte cap.
    expect(typedFieldsValid(atMax(euro.repeat(30000)))).toBe(false);
  });

  it("lets an unchanged absent reference through in edit mode, but never in create mode", () => {
    const ghost = { ...property, appliesTo: undefined };
    expect(typedFieldsValid(ghost, ghost)).toBe(true);
    expect(typedFieldsValid(ghost)).toBe(false);
    // A reference the user changed must name a class again.
    expect(
      typedFieldsValid({ ...ghost, appliesTo: "pages/customer" }, ghost),
    ).toBe(true);
    const halfRead = { ...relationship, destination: undefined };
    expect(typedFieldsValid(halfRead, halfRead)).toBe(true);
    expect(typedFieldsValid(halfRead)).toBe(false);
    // A read reference that then goes missing is not savable as absent.
    const read = { ...relationship, origin: "pages/customer" };
    expect(typedFieldsValid({ ...read, origin: undefined }, read)).toBe(false);
  });

  it("caps a column at 255 server string units, counting astral characters twice", () => {
    const withColumn = (column: string) => ({
      ...property,
      dataMapping: tableMapping,
      column,
    });
    expect(typedFieldsValid(withColumn("c".repeat(255)))).toBe(true);
    expect(typedFieldsValid(withColumn("c".repeat(256)))).toBe(false);
    expect(typedFieldsValid(withColumn(astral.repeat(127) + "c"))).toBe(true);
    expect(typedFieldsValid(withColumn(astral.repeat(128)))).toBe(false);
  });
});

describe("updatePageInput display name", () => {
  // A stale display name must not overwrite a concurrent rename, so it is sent
  // only when this edit changed it, or when nothing else would be sent.
  const pageFor = () =>
    pageOf({
      pageType: "PROPERTY",
      datatype: "STRING",
      appliesTo: "pages/customer-a",
    });

  it("omits an unchanged display name when the body changes", () => {
    const original = pageFor();
    const values = { ...pageToValues(original), body: "Updated body." };
    expect(updatedJson(original, values)).toEqual({
      pageId: "email",
      body: "Updated body.",
    });
  });

  it("sends a clear-only update without a display name", () => {
    const original = pageOf({
      pageType: "RELATIONSHIP",
      origin: "pages/customer-a",
      destination: "pages/order",
      cardinality: "MANY_TO_ONE",
    });
    const values = { ...pageToValues(original), cardinality: undefined };
    expect(updatedJson(original, values)).toEqual({
      pageId: "email",
      clearFields: ["cardinality"],
    });
  });

  it("keeps the display name when nothing else would be sent", () => {
    const original = pageFor();
    expect(updatedJson(original, pageToValues(original))).toEqual({
      pageId: "email",
      displayName: "Email",
    });
  });
});

describe("relation category labels", () => {
  it("labels each published category and shows an unknown one raw", () => {
    expect(relationCategoryLabel("CHILD_OF")).toBe("Child of");
    expect(relationCategoryLabel("EQUIVALENT_RELATIONSHIP")).toBe(
      "Equivalent relationship",
    );
    expect(relationCategoryLabel("RELATED_ASSETS")).toBe("Related to");
    expect(relationCategoryLabel("SOURCE")).toBe("Sources");
    expect(relationCategoryLabel("FUTURE_LINK")).toBe("FUTURE_LINK");
  });
});

describe("pageContextLabel", () => {
  const classNames = new Map([
    ["pages/customer", "Customer"],
    ["pages/order", "Order"],
  ]);
  const pageOf = (fields: Partial<PageSummary>) =>
    create(PageSummarySchema, { name: "pages/x", displayName: "x", ...fields });

  it("appends the class of a property", () => {
    expect(
      pageContextLabel(
        pageOf({ pageType: "PROPERTY", appliesTo: "pages/customer" }),
        classNames,
      ),
    ).toBe(" · Customer");
  });

  it("appends the origin and destination classes of a relationship", () => {
    expect(
      pageContextLabel(
        pageOf({
          pageType: "RELATIONSHIP",
          origin: "pages/customer",
          destination: "pages/order",
        }),
        classNames,
      ),
    ).toBe(" · Customer → Order");
  });

  it("shows Unavailable class for an absent reference or one outside the readable list", () => {
    expect(pageContextLabel(pageOf({ pageType: "PROPERTY" }), classNames)).toBe(
      " · Unavailable class",
    );
    expect(
      pageContextLabel(
        pageOf({ pageType: "PROPERTY", appliesTo: "pages/gone" }),
        classNames,
      ),
    ).toBe(" · Unavailable class");
    expect(
      pageContextLabel(
        pageOf({ pageType: "RELATIONSHIP", origin: "pages/customer" }),
        classNames,
      ),
    ).toBe(" · Customer → Unavailable class");
  });

  it("is undefined while the class names are loading or failed", () => {
    const property = pageOf({
      pageType: "PROPERTY",
      appliesTo: "pages/customer",
    });
    expect(pageContextLabel(property, undefined)).toBeUndefined();
  });

  it("is undefined for Default, Class and unknown page types", () => {
    for (const pageType of ["DEFAULT", "CLASS", "FUTURE_KIND"]) {
      expect(
        pageContextLabel(pageOf({ pageType }), classNames),
      ).toBeUndefined();
    }
    expect(pageContextLabel(pageOf({}), classNames)).toBeUndefined();
  });
});

it("rejects a property mapping to a non-table asset", () => {
  expect(
    typedFieldsValid({
      ...defaults,
      pageType: "PROPERTY",
      datatype: "STRING",
      appliesTo: "pages/customer-a",
      dataMapping: {
        assetType: "ASSET_TYPE_EXTERNAL_URL",
        assetId: "https://example.org/score",
      },
    }),
  ).toBe(false);
});

it("preserves an unchanged unknown saved mapping during an unrelated edit", () => {
  const saved = {
    ...defaults,
    pageType: "PROPERTY",
    datatype: "STRING",
    appliesTo: "pages/customer-a",
    dataMapping: { assetType: "ASSET_TYPE_FUTURE", assetId: "future/asset" },
  };
  expect(typedFieldsValid({ ...saved, description: "Updated" }, saved)).toBe(
    true,
  );
});
