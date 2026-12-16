//! The typed-page REST contract: the flat REST keys of PROPERTY, CLASS and
//! RELATIONSHIP pages, the update mask and body rules, and the list filters.
//! Every raw typed key is read or written here; mapping.rs and the page
//! service delegate to these functions.

use serde_json::{json, Map, Value};

use connectrpc::ConnectError;

use crate::mapping::{optional_string, required_string, MappingResult};
use crate::proto::uc::v1::{
    CreatePageRequestView, ListPagesRequestView, Page, PageDataMapping, PageSummary,
    UpdatePageRequestView,
};
use crate::services::knowledge_filter_clause;

/// The only asset type a PROPERTY column may name.
const TABLE_ASSET_TYPE: &str = "ASSET_TYPE_UC_TABLE";

/// The typed fields a clear may name. Each is also its REST key and its mask
/// name. Page type is immutable and the others are required by their type, so
/// they cannot be cleared.
const CLEARABLE_FIELDS: [&str; 4] = ["data_mapping", "column", "cardinality", "axioms"];

/// The typed fields of one page as read from a REST page object. Unknown
/// values are kept as they arrive so a newer server's values survive.
struct TypedFields {
    page_type: String,
    datatype: Option<String>,
    applies_to: Option<String>,
    data_mapping: Option<PageDataMapping>,
    column: Option<String>,
    origin: Option<String>,
    destination: Option<String>,
    cardinality: Option<String>,
    axioms: Option<String>,
}

impl TypedFields {
    fn read(value: &Value) -> MappingResult<Self> {
        Ok(Self {
            page_type: optional_string(value, "page_type").unwrap_or_default(),
            datatype: optional_string(value, "datatype"),
            applies_to: optional_string(value, "applies_to"),
            data_mapping: data_mapping(value)?,
            column: optional_string(value, "column"),
            origin: optional_string(value, "origin"),
            destination: optional_string(value, "destination"),
            cardinality: optional_string(value, "cardinality"),
            axioms: optional_string(value, "axioms"),
        })
    }
}

/// Reads the typed fields of a page object into `page`.
pub(crate) fn read_page_fields(value: &Value, page: &mut Page) -> MappingResult<()> {
    let typed = TypedFields::read(value)?;
    page.page_type = typed.page_type;
    page.datatype = typed.datatype;
    page.applies_to = typed.applies_to;
    page.data_mapping = typed.data_mapping.into();
    page.column = typed.column;
    page.origin = typed.origin;
    page.destination = typed.destination;
    page.cardinality = typed.cardinality;
    page.axioms = typed.axioms;
    Ok(())
}

/// Reads the typed fields of a page object into a list row.
pub(crate) fn read_summary_fields(value: &Value, page: &mut PageSummary) -> MappingResult<()> {
    let typed = TypedFields::read(value)?;
    page.page_type = typed.page_type;
    page.datatype = typed.datatype;
    page.applies_to = typed.applies_to;
    page.data_mapping = typed.data_mapping.into();
    page.column = typed.column;
    page.origin = typed.origin;
    page.destination = typed.destination;
    page.cardinality = typed.cardinality;
    page.axioms = typed.axioms;
    Ok(())
}

fn data_mapping(value: &Value) -> MappingResult<Option<PageDataMapping>> {
    value
        .get("data_mapping")
        .filter(|mapping| !mapping.is_null())
        .map(|mapping| {
            Ok(PageDataMapping {
                asset_type: required_string(mapping, "asset_type")?,
                asset_id: required_string(mapping, "asset_id")?,
                ..Default::default()
            })
        })
        .transpose()
}

/// Adds the typed fields a create sets to the request body.
pub(crate) fn append_create_fields(
    body: &mut Map<String, Value>,
    request: &CreatePageRequestView<'_>,
) -> Result<(), ConnectError> {
    let mapping = request.data_mapping.as_option();
    check_column(request.column, mapping.map(|m| m.asset_type))?;
    if let Some(applies_to) = request.applies_to {
        check_reference("applies_to", applies_to)?;
    }
    if let Some(origin) = request.origin {
        check_reference("origin", origin)?;
    }
    if let Some(destination) = request.destination {
        check_reference("destination", destination)?;
    }
    let fields = [
        ("page_type", request.page_type.map(|v| json!(v))),
        ("datatype", request.datatype.map(|v| json!(v))),
        ("applies_to", request.applies_to.map(|v| json!(v))),
        ("data_mapping", mapping.map(mapping_body)),
        ("column", request.column.map(|v| json!(v))),
        ("origin", request.origin.map(|v| json!(v))),
        ("destination", request.destination.map(|v| json!(v))),
        ("cardinality", request.cardinality.map(|v| json!(v))),
        ("axioms", request.axioms.map(|v| json!(v))),
    ];
    for (key, value) in fields {
        if let Some(value) = value {
            body.insert(key.to_string(), value);
        }
    }
    Ok(())
}

/// Adds the typed fields an update changes to the mask and the body.
///
/// A cleared field is named in the mask and its key is left out of the body.
/// An unchanged field is in neither. The mask keeps Page field order.
pub(crate) fn append_update_fields(
    body: &mut Map<String, Value>,
    mask: &mut Vec<&'static str>,
    request: &UpdatePageRequestView<'_>,
) -> Result<(), ConnectError> {
    let cleared = |name: &str| request.clear_fields.iter().any(|field| *field == name);
    for field in request.clear_fields.iter() {
        if !CLEARABLE_FIELDS.contains(field) {
            return Err(ConnectError::invalid_argument(format!(
                "{field} cannot be cleared"
            )));
        }
    }
    let mapping = request.data_mapping.as_option();
    if cleared("data_mapping") && request.column.is_some() {
        return Err(ConnectError::invalid_argument(
            "column requires data_mapping",
        ));
    }
    if let Some(applies_to) = request.applies_to {
        check_reference("applies_to", applies_to)?;
    }
    if let Some(origin) = request.origin {
        check_reference("origin", origin)?;
    }
    if let Some(destination) = request.destination {
        check_reference("destination", destination)?;
    }
    // A column with no mapping in the request is checked by UC against the
    // mapping the page already has.
    if mapping.is_some() {
        check_column(request.column, mapping.map(|m| m.asset_type))?;
    }
    let set = [
        ("datatype", request.datatype.is_some()),
        ("applies_to", request.applies_to.is_some()),
        ("data_mapping", mapping.is_some()),
        ("column", request.column.is_some()),
        ("origin", request.origin.is_some()),
        ("destination", request.destination.is_some()),
        ("cardinality", request.cardinality.is_some()),
        ("axioms", request.axioms.is_some()),
    ];
    for (name, is_set) in set {
        if is_set && cleared(name) {
            return Err(ConnectError::invalid_argument(format!(
                "{name} is both set and cleared"
            )));
        }
    }
    let fields: [(&'static str, Option<Value>); 8] = [
        ("datatype", request.datatype.map(|v| json!(v))),
        ("applies_to", request.applies_to.map(|v| json!(v))),
        ("data_mapping", mapping.map(mapping_body)),
        ("column", request.column.map(|v| json!(v))),
        ("origin", request.origin.map(|v| json!(v))),
        ("destination", request.destination.map(|v| json!(v))),
        ("cardinality", request.cardinality.map(|v| json!(v))),
        ("axioms", request.axioms.map(|v| json!(v))),
    ];
    for (name, value) in fields {
        match value {
            Some(value) => {
                mask.push(name);
                body.insert(name.to_string(), value);
            }
            None if cleared(name) => mask.push(name),
            None => {}
        }
    }
    Ok(())
}

/// Adds the typed list filters to the `filter` clauses, in REST order. Each
/// reference must be a page resource name; UC checks everything else.
pub(crate) fn append_filter_clauses(
    clauses: &mut Vec<String>,
    request: &ListPagesRequestView<'_>,
) -> Result<(), ConnectError> {
    if let Some(page_type) = request.page_type {
        clauses.push(knowledge_filter_clause("page_type", page_type));
    }
    for (field, value) in [
        ("applies_to", request.applies_to),
        ("origin", request.origin),
        ("destination", request.destination),
    ] {
        if let Some(reference) = value {
            check_reference(field, reference)?;
            clauses.push(knowledge_filter_clause(field, reference));
        }
    }
    Ok(())
}

fn mapping_body(mapping: &crate::proto::uc::v1::__buffa::view::PageDataMappingView<'_>) -> Value {
    json!({"asset_type": mapping.asset_type, "asset_id": mapping.asset_id})
}

/// A typed reference from authoring or filtering is a page resource name,
/// pages/{page_id}.
fn check_reference(field: &str, reference: &str) -> Result<(), ConnectError> {
    match reference.strip_prefix("pages/") {
        Some(id) if !id.is_empty() && !id.contains('/') => Ok(()),
        _ => Err(ConnectError::invalid_argument(format!(
            "{field} must be a page resource name, pages/{{page_id}}"
        ))),
    }
}

/// A column is named only with a table mapping. `asset_type` is the mapping's
/// type when the request sets one.
fn check_column(column: Option<&str>, asset_type: Option<&str>) -> Result<(), ConnectError> {
    match (column, asset_type) {
        (Some(_), Some(asset_type)) if asset_type != TABLE_ASSET_TYPE => Err(
            ConnectError::invalid_argument("column needs a table data_mapping"),
        ),
        (Some(_), None) => Err(ConnectError::invalid_argument(
            "column needs a table data_mapping",
        )),
        _ => Ok(()),
    }
}
