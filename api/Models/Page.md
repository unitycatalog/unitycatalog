# Page
## Properties

| Name | Type | Description | Notes |
|------------ | ------------- | ------------- | -------------|
| **name** | **String** | Output only. Resource name, pages/{page_id}. | [optional] [default to null] |
| **domain** | **String** | The page&#39;s domain, domains/{domain_id}; required on create and immutable. | [optional] [default to null] |
| **display\_name** | **String** | Required on create; unique among published pages in the domain. DEFAULT and CLASS share a scope; PROPERTY is scoped by applies_to; RELATIONSHIP by origin and destination. On create or when updated, the name must not contain C0 control characters (U+0000–U+001F) or U+007F.  | [optional] [default to null] |
| **body** | **String** | Markdown body, at most 1 MiB in UTF-8; omitted from page list items. Retrieve it with GET /knowledge/pages/{page_id}.  | [optional] [default to null] |
| **synonyms** | **List** | Alternate names, trimmed, de-duplicated and sorted. | [optional] [default to null] |
| **description** | **String** | Optional for DEFAULT, PROPERTY and RELATIONSHIP pages; required, and not blank, for a CLASS page. | [optional] [default to null] |
| **page\_type** | [**PageType**](PageType.md) |  | [optional] [default to null] |
| **datatype** | [**PropertyDatatype**](PropertyDatatype.md) | OSS extension: PROPERTY only, required there. | [optional] [default to null] |
| **applies\_to** | **String** | OSS extension: PROPERTY only, required there: the CLASS page the property belongs to, pages/{page_id}. Absent on read when the caller can&#39;t read the referenced page, or it is not served.  | [optional] [default to null] |
| **data\_mapping** | [**PageDataMapping**](PageDataMapping.md) | OSS extension: PROPERTY only, optional: one of the DATA_MAPPING links of the applies_to class. Absent on read when the caller can&#39;t read the mapped asset.  | [optional] [default to null] |
| **column** | **String** | OSS extension: PROPERTY only, optional, and only with a table data_mapping: a column name of that table, checked against the table&#39;s columns. Absent on read when data_mapping is.  | [optional] [default to null] |
| **origin** | **String** | OSS extension: RELATIONSHIP only, required there; the origin CLASS page, pages/{page_id}. Absent on read when the caller can&#39;t read the referenced page, or it is not served.  | [optional] [default to null] |
| **destination** | **String** | OSS extension: RELATIONSHIP only, required there; the destination CLASS page, pages/{page_id}. Absent on read when the caller can&#39;t read the referenced page, or it is not served.  | [optional] [default to null] |
| **cardinality** | [**RelationshipCardinality**](RelationshipCardinality.md) | OSS extension: RELATIONSHIP only, optional. | [optional] [default to null] |
| **axioms** | **String** | OSS extension: RELATIONSHIP only, optional: additional OWL or SHACL statements in Turtle, stored as text and not parsed by the server, at most 64 KiB in UTF-8.  | [optional] [default to null] |
| **state** | [**PageState**](PageState.md) |  | [optional] [default to null] |
| **owner\_ids** | **List** | Principal email; defaults to the caller on create and accepts one existing user on update. | [optional] [default to null] |
| **create\_time** | **Date** | Output only. The page&#39;s creation time. | [optional] [default to null] |
| **update\_time** | **Date** | Output only. The page&#39;s last update time. | [optional] [default to null] |

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)

